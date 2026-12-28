#!/usr/bin/env python3

from pathlib import Path
import argparse
import json

ROOT = Path(__file__).resolve().parents[1]

METRICS = (
    "statements",
    "branches",
    "functions",
    "lines",
)

def check(condition, message):
    if not condition:
        raise RuntimeError(message)

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--report",
        required=True,
        type=Path,
    )

    parser.add_argument(
        "--record",
        action="store_true",
    )

    args = parser.parse_args()

    report = json.loads(args.report.read_text())

    counters = report["total"]

    measured = {}

    for metric in METRICS:

        covered = int(counters[metric]["covered"])
        total = int(counters[metric]["total"])

        check(total > 0, "Missing coverage: " + metric)

        check(
            0 <= covered <= total,
            "Invalid coverage counters"
        )

        measured[metric] = {
            "covered": covered,
            "total": total,
        }

        print(
            f"{metric:12s}: "
            f"{covered}/{total} "
            f"({covered / total * 100:.2f}%)"
        )

    reference = ROOT / "docs/frontend-coverage-baseline.json"

    if args.record:

        check(
            not reference.exists(),
            "Refusing to overwrite measured coverage reference"
        )

        reference.write_text(
            json.dumps(measured, indent=2) + "\n"
        )

        print("[PASS] Measured frontend coverage recorded")

        return

    baseline = json.loads(reference.read_text())

    for metric in METRICS:

        previous = baseline[metric]
        current = measured[metric]

        check(
            current["covered"] * previous["total"]
            >= previous["covered"] * current["total"],
            "Frontend coverage regression: " + metric
        )

    print("[PASS] Frontend coverage non-regression gate")

if __name__ == "__main__":
    main()
