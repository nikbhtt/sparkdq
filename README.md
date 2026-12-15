# sparkdq

Declarative data-quality checks for Spark DataFrames. You write the rules in YAML,
sparkdq runs them in **one scan of the data**, writes a JSON, Markdown or HTML
report, splits bad rows into a quarantine table, and exits non-zero so a pipeline or
CI job stops before bad data reaches a dashboard.

## The problem

Most data pipelines don't fail loudly. A duplicated batch, a null foreign key or a
new status code slips into the warehouse, and someone finds out a week later from a
wrong number in a report. The usual fixes are hand-written `assert`s that each scan
the table again, or a big framework that takes a sprint to set up. sparkdq aims for
the middle: a single YAML file per dataset, plain PySpark, and nothing to deploy.

## Quick start

```bash
pip install -e .            # needs Java 17+ for Spark
python examples/make_data.py
sparkdq run --suite examples/orders.yml --data examples/orders.csv \
  --ref customers=examples/customers.csv --now 2026-12-15T09:00:00 \
  --html report.html --json report.json --quarantine bad_rows/
echo $?   # 1: error-level checks failed
```

The demo dataset is a fictional shop with ten planted defects. sparkdq catches every
one ([examples/report.md](examples/report.md)):

| Status | Check | Observed |
|---|---|---|
| FAIL | unique_order_id | 2 duplicate keys covering 4 rows |
| FAIL | not_null_customer_id | 3 of 200 rows fail |
| FAIL | customer_exists | 2 of 200 rows fail (orphan customer ids) |
| FAIL | in_set_status | 2 of 200 rows fail (`shiped`, `cancelled??`) |
| FAIL | between_amount | 1 of 200 rows fail (negative amount) |
| FAIL | email_format | 1 of 200 rows fail |
| WARN | currency_mostly_inr | 2 of 200 rows fail (pass rate 99.00%, needs 99.50%) |

## Suite format

```yaml
dataset: orders
checks:
  - type: unique
    columns: [order_id]            # one column or a composite key
  - type: not_null
    column: customer_id
  - type: references               # foreign key into another dataset
    column: customer_id
    dataset: customers             # supplied with --ref customers=path
    ref_column: customer_id
  - type: in_set
    column: currency
    values: [INR]
    mostly: 0.995                  # pass if at least 99.5% of rows comply
    severity: warn                 # reported, but does not fail the run
```

| Type | Level | Parameters |
|---|---|---|
| `not_null` | row | `column` |
| `in_set` | row | `column`, `values` |
| `between` | row | `column`, `min` and/or `max` |
| `regex` | row | `column`, `pattern` (Java regex, searched, so anchor with `^...$`) |
| `expression` | row | `expr`, any Spark SQL boolean; a null result counts as a failure |
| `references` | row | `column`, `dataset`, `ref_column` |
| `unique` | table | `columns` |
| `row_count` | table | `min` and/or `max` |
| `freshness` | table | `column`, `max_age_hours` |

Every check also takes `name`, `severity` (`error` or `warn`) and `description`.
Row-level checks take `mostly`. Nulls only fail `not_null` and `expression`; the
other row checks skip them, so one missing value is not counted three times.

## Using it from PySpark

```python
from sparkdq import load_suite, run_suite, quarantine

suite = load_suite("orders.yml")
result = run_suite(orders_df, suite, references={"customers": customers_df})
if not result.ok:
    good, bad = quarantine(orders_df, suite, references={"customers": customers_df})
    bad.write.mode("append").parquet("s3://lake/quarantine/orders/")
    raise SystemExit(f"{len(result.errors)} data-quality checks failed")
```

`bad` keeps the original columns plus `_dq_failures`, an array naming the checks each
row broke, so whoever fixes the data knows exactly what is wrong with each record.

## Design decisions

- **One pass.** Every row-level check becomes a `sum(when(fail, 1))` inside a single
  `agg`, and freshness maxima ride along in the same job. Uniqueness needs its own
  group-by, and reference checks add one left join each. Sample rows are only fetched
  for checks that failed.
- **Fail before Spark starts.** The suite is validated when it is loaded (unknown types,
  bad regexes, min greater than max, duplicate names) and again against the DataFrame
  schema, so a typo in a column name is a clear error, not a Spark stack trace.
- **Exit codes for pipelines.** `0` all error checks pass, `1` at least one failed,
  `2` the suite or input is invalid.
- **Untrusted values stay inert.** The HTML report escapes every value it prints.
  The `expression` check runs the SQL in your suite file, so treat suite files like code.

## Tests

```bash
pip install -e ".[dev]"
pytest -q
```

20 tests run against a real local Spark session: spec validation, each check type,
null handling, `mostly`, warn severity, composite keys, reference joins, empty data,
quarantine labels, HTML escaping and the CLI end to end on the demo data. CI runs them
on Python 3.10 and 3.12 with Java 17.

## Limits

- Freshness uses `unix_timestamp`, so string timestamps are read in the session time
  zone. The CLI sets that to UTC.
- `unique` treats null as a value, as Spark's `groupBy` does.
- This is a library and CLI, not a scheduler or a metrics store. It's meant to slot
  into the job you already run.

## License

MIT
