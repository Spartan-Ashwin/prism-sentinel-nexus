#!/usr/bin/env python3
"""Summarize WARN/ERROR/Exception/HTTP 5xx lines from application or container logs.

Usage:
  python3 scripts/log-error-summary.py app.log [other.log ...]
  docker logs prism-command 2>&1 | python3 scripts/log-error-summary.py
  python3 scripts/log-error-summary.py --top 5 --json app.log
  python3 scripts/log-error-summary.py --fail-on-error app.log
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from typing import Iterable

LEVEL_RE = re.compile(r"\b(ERROR|WARN|WARNING|FATAL)\b")
HTTP_5XX_RE = re.compile(r"\bHTTP(?:/\d(?:\.\d)?)?\s+5\d\d\b|\bstatus[=:]\s*5\d\d\b", re.IGNORECASE)
EXC_RE = re.compile(r"\b([A-Za-z0-9_]+(?:Exception|Error))(?::|\b)")
TS_PREFIX_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}[.,]?\d*(?:Z|[+-]\d{2}:?\d{2})?\s*")


def normalize_signature(line: str) -> str:
    cleaned = TS_PREFIX_RE.sub("", line.strip())
    cleaned = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<UUID>", cleaned)
    cleaned = re.sub(r"\b\d{4,}\b", "<NUM>", cleaned)
    return cleaned[:160]


def analyze(lines: Iterable[str], top_n: int) -> dict:
    total = 0
    errors = 0
    warnings = 0
    http_5xx = 0
    exceptions: Counter[str] = Counter()
    signatures: Counter[str] = Counter()
    recent_errors: list[str] = []

    for raw in lines:
        line = raw.rstrip("\n")
        total += 1

        level_match = LEVEL_RE.search(line)
        is_5xx = bool(HTTP_5XX_RE.search(line))
        exc_match = EXC_RE.search(line)

        if is_5xx:
            http_5xx += 1

        if level_match:
            lvl = level_match.group(1)
            if lvl in ("ERROR", "FATAL"):
                errors += 1
                signatures[normalize_signature(line)] += 1
                recent_errors.append(line[:220])
                if len(recent_errors) > 5:
                    recent_errors.pop(0)
            else:
                warnings += 1
        elif is_5xx:
            errors += 1
            signatures[normalize_signature(line)] += 1
            recent_errors.append(line[:220])
            if len(recent_errors) > 5:
                recent_errors.pop(0)

        if exc_match and (level_match or is_5xx or "Caused by:" in line):
            exceptions[exc_match.group(1)] += 1

    return {
        "total_lines": total,
        "error_lines": errors,
        "warn_lines": warnings,
        "http_5xx_lines": http_5xx,
        "top_exceptions": exceptions.most_common(top_n),
        "top_error_signatures": signatures.most_common(top_n),
        "recent_errors": recent_errors,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Summarize errors and warnings in logs.")
    parser.add_argument("files", nargs="*", help="Log files to inspect (defaults to stdin).")
    parser.add_argument("--top", type=int, default=5, help="Number of top signatures/exceptions.")
    parser.add_argument("--json", action="store_true", help="Emit JSON output.")
    parser.add_argument("--fail-on-error", action="store_true", help="Exit 1 if any errors found.")
    args = parser.parse_args()

    if args.files:
        def iter_files() -> Iterable[str]:
            for path in args.files:
                with open(path, "r", encoding="utf-8", errors="replace") as fh:
                    yield from fh
        summary = analyze(iter_files(), args.top)
    else:
        summary = analyze(sys.stdin, args.top)

    if args.json:
        print(json.dumps(summary, indent=2))
    else:
        print("=== Log Error Summary ===")
        print(f"Total lines:    {summary['total_lines']}")
        print(f"ERROR/FATAL:    {summary['error_lines']}")
        print(f"WARN/WARNING:   {summary['warn_lines']}")
        print(f"HTTP 5xx hits:  {summary['http_5xx_lines']}")

        if summary["top_exceptions"]:
            print("\nTop Exceptions:")
            for name, count in summary["top_exceptions"]:
                print(f"  {count:>4}x  {name}")

        if summary["top_error_signatures"]:
            print("\nTop Error Signatures:")
            for sig, count in summary["top_error_signatures"]:
                print(f"  {count:>4}x  {sig}")

        if summary["recent_errors"]:
            print("\nMost Recent Errors:")
            for line in summary["recent_errors"]:
                print(f"  - {line}")

    if args.fail_on_error and summary["error_lines"] > 0:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
