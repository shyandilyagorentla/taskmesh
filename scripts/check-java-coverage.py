#!/usr/bin/env python3

from pathlib import Path
import argparse
import json
import xml.etree.ElementTree as ET

def resolve_repository_root():
    for candidate in Path(__file__).resolve().parents:
        if (
            (candidate / ".git").exists()
            and (candidate / "pom.xml").is_file()
            and all(
                (candidate / module / "pom.xml").is_file()
                for module in ("common", "backend", "worker")
            )
        ):
            return candidate

    raise RuntimeError(
        "Unable to locate the TaskMesh repository root"
    )


ROOT = resolve_repository_root()

MODULES = ("common", "backend", "worker")

METRICS = ("INSTRUCTION", "BRANCH", "LINE", "METHOD", "CLASS")

def check(condition, message):
    if not condition:
        raise RuntimeError(message)

def counters(element):
    result = {}

    for counter in element.findall("counter"):
        covered = int(counter.attrib["covered"])
        missed = int(counter.attrib["missed"])

        check(
            covered >= 0 and missed >= 0,
            "Invalid coverage counter"
        )

        result[counter.attrib["type"]] = {
            "covered": covered,
            "total": covered + missed
        }

    return result

def snapshot():
    modules = {}
    classes = {}

    for module in MODULES:
        report = (
            ROOT / module
            / "target/site/jacoco/jacoco.xml"
        )

        check(
            report.is_file(),
            "Missing JaCoCo report: " + str(report)
        )

        document = ET.parse(report).getroot()

        metrics = counters(document)

        for metric in METRICS:
            check(
                metric in metrics
                and metrics[metric]["total"] > 0,
                f"Missing {module} {metric} counters"
            )

        check(
            metrics["LINE"]["covered"] > 0,
            f"No executed production lines: {module}"
        )

        modules[module] = metrics

        classes[module] = {
            item.attrib["name"]: counters(item)
            for item in document.findall("package/class")
        }

        check(bool(classes[module]),
              "Missing class coverage: " + module)

    return {
        "modules": modules,
        "classes": classes
    }

def percentage(counter):
    return counter["covered"] / counter["total"] * 100

def compare(reference, current):
    regressions = []

    for module in MODULES:
        print()
        print(module.upper())

        for metric in METRICS:
            old = reference["modules"][module][metric]
            new = current["modules"][module][metric]

            old_percent = percentage(old)
            new_percent = percentage(new)

            print(
                f"  {metric:12s} "
                f"{old_percent:7.2f}% -> "
                f"{new_percent:7.2f}% "
                f"({new_percent - old_percent:+.2f} pp)"
            )

            # Compare exact ratios rather than rounded percentages.
            if metric in ("LINE", "BRANCH", "INSTRUCTION"):
                if (
                    new["covered"] * old["total"]
                    < old["covered"] * new["total"]
                ):
                    regressions.append(
                        f"{module}: {metric}"
                    )

    check(
        not regressions,
        "Coverage regression: " + ", ".join(regressions)
    )

    print()
    print("[PASS] Java coverage non-regression gate")

def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--baseline",
        type=Path,
        default=ROOT / "docs/java-coverage-baseline.json"
    )

    parser.add_argument(
        "--record",
        type=Path,
        help="Record a measured coverage snapshot"
    )

    parser.add_argument(
        "--output",
        type=Path,
        help="Write current module and class coverage"
    )

    args = parser.parse_args()

    current = snapshot()

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(current, indent=2) + "\n")

    if args.record:
        check(
            not args.record.exists(),
            "Refusing to overwrite existing coverage baseline"
        )

        args.record.parent.mkdir(parents=True, exist_ok=True)

        args.record.write_text(
            json.dumps(current, indent=2) + "\n"
        )

        for module, metrics in current["modules"].items():
            print(
                module,
                "line:", f'{percentage(metrics["LINE"]):.2f}%',
                "branch:", f'{percentage(metrics["BRANCH"]):.2f}%'
            )

        print("[PASS] Measured coverage baseline recorded")

        return

    reference = json.loads(args.baseline.read_text())

    compare(reference, current)

if __name__ == "__main__":
    main()
