"""Suite specification: YAML in, validated Check objects out."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


class SpecError(ValueError):
    """The suite file is invalid or does not match the data."""


# check type -> (required params, optional params)
CHECK_TYPES: dict[str, tuple[set[str], set[str]]] = {
    "not_null": ({"column"}, set()),
    "unique": ({"columns"}, set()),
    "in_set": ({"column", "values"}, set()),
    "between": ({"column"}, {"min", "max"}),
    "regex": ({"column", "pattern"}, set()),
    "expression": ({"expr"}, set()),
    "row_count": (set(), {"min", "max"}),
    "freshness": ({"column", "max_age_hours"}, set()),
    "references": ({"column", "dataset", "ref_column"}, set()),
}

# checks that judge one row at a time (they can quarantine rows)
ROW_LEVEL = {"not_null", "in_set", "between", "regex", "expression", "references"}

COMMON = {"type", "name", "severity", "mostly", "description"}
_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,80}$")


@dataclass(frozen=True)
class Check:
    type: str
    name: str
    params: dict[str, Any]
    severity: str = "error"
    mostly: float = 1.0
    description: str = ""

    @property
    def row_level(self) -> bool:
        return self.type in ROW_LEVEL

    def columns(self) -> list[str]:
        if "columns" in self.params:
            return list(self.params["columns"])
        if "column" in self.params:
            return [self.params["column"]]
        return []


@dataclass
class Suite:
    dataset: str
    checks: list[Check] = field(default_factory=list)

    def validate_against(self, schema_columns: list[str],
                         references: dict[str, list[str]] | None = None) -> None:
        """Fail early, before any Spark job runs, if a check names a column the data lacks."""
        cols = set(schema_columns)
        references = references or {}
        problems = []
        for c in self.checks:
            for col in c.columns():
                if col not in cols:
                    problems.append(f"{c.name}: column '{col}' not in data (has: {', '.join(sorted(cols))})")
            if c.type == "references":
                ds = c.params["dataset"]
                if ds not in references:
                    problems.append(f"{c.name}: reference dataset '{ds}' was not supplied")
                elif c.params["ref_column"] not in references[ds]:
                    problems.append(f"{c.name}: column '{c.params['ref_column']}' not in reference '{ds}'")
        if problems:
            raise SpecError("; ".join(problems))


def _auto_name(ctype: str, params: dict[str, Any]) -> str:
    target = params.get("column") or "_".join(params.get("columns", []))
    return f"{ctype}_{target}" if target else ctype


def parse_suite(raw: dict[str, Any]) -> Suite:
    if not isinstance(raw, dict):
        raise SpecError("suite must be a mapping with 'dataset' and 'checks'")
    dataset = raw.get("dataset")
    if not isinstance(dataset, str) or not dataset:
        raise SpecError("suite needs a 'dataset' name")
    items = raw.get("checks")
    if not isinstance(items, list) or not items:
        raise SpecError("suite needs a non-empty 'checks' list")

    checks: list[Check] = []
    seen: set[str] = set()
    for i, item in enumerate(items, 1):
        where = f"check #{i}"
        if not isinstance(item, dict):
            raise SpecError(f"{where}: must be a mapping")
        ctype = item.get("type")
        if ctype not in CHECK_TYPES:
            raise SpecError(f"{where}: unknown type {ctype!r}; known: {', '.join(sorted(CHECK_TYPES))}")
        required, optional = CHECK_TYPES[ctype]
        params = {k: v for k, v in item.items() if k not in COMMON}
        missing = required - params.keys()
        if missing:
            raise SpecError(f"{where} ({ctype}): missing {', '.join(sorted(missing))}")
        extra = params.keys() - required - optional
        if extra:
            raise SpecError(f"{where} ({ctype}): unexpected {', '.join(sorted(extra))}")

        if ctype == "unique":
            cols = params["columns"]
            if isinstance(cols, str):
                params["columns"] = [cols]
            elif not (isinstance(cols, list) and cols and all(isinstance(c, str) for c in cols)):
                raise SpecError(f"{where}: 'columns' must be a column name or a list of names")
        if ctype == "in_set" and not (isinstance(params["values"], list) and params["values"]):
            raise SpecError(f"{where}: 'values' must be a non-empty list")
        if ctype in ("between", "row_count"):
            if "min" not in params and "max" not in params:
                raise SpecError(f"{where}: give 'min', 'max' or both")
            for b in ("min", "max"):
                if b in params and not isinstance(params[b], (int, float)):
                    raise SpecError(f"{where}: '{b}' must be a number")
            if "min" in params and "max" in params and params["min"] > params["max"]:
                raise SpecError(f"{where}: min is greater than max")
        if ctype == "regex":
            try:
                re.compile(params["pattern"])
            except re.error as e:
                raise SpecError(f"{where}: bad regex: {e}") from None
        if ctype == "freshness":
            h = params["max_age_hours"]
            if not isinstance(h, (int, float)) or h <= 0:
                raise SpecError(f"{where}: 'max_age_hours' must be a positive number")

        severity = item.get("severity", "error")
        if severity not in ("error", "warn"):
            raise SpecError(f"{where}: severity must be 'error' or 'warn'")
        mostly = item.get("mostly", 1.0)
        if not isinstance(mostly, (int, float)) or not 0 < mostly <= 1:
            raise SpecError(f"{where}: 'mostly' must be in (0, 1]")
        if "mostly" in item and ctype not in ROW_LEVEL:
            raise SpecError(f"{where}: 'mostly' only applies to row-level checks")

        name = item.get("name") or _auto_name(ctype, params)
        if not _NAME_RE.match(name):
            raise SpecError(f"{where}: name {name!r} must be 1-80 chars of letters, digits, _ . -")
        if name in seen:
            raise SpecError(f"{where}: duplicate check name {name!r}")
        seen.add(name)
        checks.append(Check(ctype, name, params, severity, float(mostly), item.get("description", "")))
    return Suite(dataset, checks)


def load_suite(path: str | Path) -> Suite:
    try:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except yaml.YAMLError as e:
        raise SpecError(f"{path}: invalid YAML: {e}") from None
    return parse_suite(raw)
