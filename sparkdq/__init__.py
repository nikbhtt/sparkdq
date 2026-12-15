"""sparkdq: declarative data-quality checks for Spark DataFrames."""

from .spec import Check, Suite, SpecError, load_suite, parse_suite
from .engine import CheckResult, SuiteResult, run_suite, quarantine

__all__ = [
    "Check", "Suite", "SpecError", "load_suite", "parse_suite",
    "CheckResult", "SuiteResult", "run_suite", "quarantine",
]
__version__ = "0.1.0"
