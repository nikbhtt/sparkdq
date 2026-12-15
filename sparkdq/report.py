"""JSON, Markdown and self-contained HTML reports."""

from __future__ import annotations

import html
import json
from pathlib import Path

from .engine import SuiteResult


def write_json(result: SuiteResult, path: str | Path) -> None:
    Path(path).write_text(json.dumps(result.to_dict(), indent=2, default=str) + "\n", encoding="utf-8")


def _status(r) -> str:
    if r.passed:
        return "PASS"
    return "FAIL" if r.severity == "error" else "WARN"


def markdown(result: SuiteResult) -> str:
    head = "PASSED" if result.ok else "FAILED"
    lines = [f"# Data quality: {result.dataset} ({head})", "",
             f"{result.rows} rows, {len(result.results)} checks, {len(result.errors)} errors, "
             f"{len(result.warnings)} warnings, {result.seconds:.2f}s", "",
             "| Status | Check | Type | Observed |", "|---|---|---|---|"]
    for r in result.results:
        obs = r.observed.replace("|", "\\|")
        lines.append(f"| {_status(r)} | {r.name} | {r.type} | {obs} |")
    return "\n".join(lines) + "\n"


_CSS = """body{font-family:system-ui,sans-serif;margin:2rem;color:#1b2430}
table{border-collapse:collapse;width:100%}td,th{border:1px solid #d5dbe3;padding:.45rem;text-align:left;vertical-align:top}
th{background:#eef2f7}.PASS{color:#11703a;font-weight:600}.FAIL{color:#b3261e;font-weight:600}.WARN{color:#8a5a00;font-weight:600}
code{background:#f3f5f8;padding:0 .2rem}details{margin-top:.3rem}"""


def html_report(result: SuiteResult) -> str:
    e = html.escape
    head = "PASSED" if result.ok else "FAILED"
    rows = []
    for r in result.results:
        sample = ""
        if r.samples:
            items = "".join(f"<li><code>{e(json.dumps(s, default=str))}</code></li>" for s in r.samples)
            sample = f"<details><summary>{len(r.samples)} sample rows</summary><ul>{items}</ul></details>"
        st = _status(r)
        rows.append(f"<tr><td class='{st}'>{st}</td><td>{e(r.name)}</td><td>{e(r.type)}</td>"
                    f"<td>{e(', '.join(r.columns))}</td><td>{e(r.observed)}{sample}</td></tr>")
    return (f"<!doctype html><html lang='en'><head><meta charset='utf-8'>"
            f"<title>Data quality: {e(result.dataset)}</title><style>{_CSS}</style></head><body>"
            f"<h1>Data quality: {e(result.dataset)} <span class='{'PASS' if result.ok else 'FAIL'}'>{head}</span></h1>"
            f"<p>{result.rows} rows, {len(result.results)} checks, {len(result.errors)} errors, "
            f"{len(result.warnings)} warnings, {result.seconds:.2f}s</p>"
            f"<table><thead><tr><th>Status</th><th>Check</th><th>Type</th><th>Columns</th><th>Observed</th></tr></thead>"
            f"<tbody>{''.join(rows)}</tbody></table></body></html>\n")
