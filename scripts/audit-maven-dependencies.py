#!/usr/bin/env python3

"""Check resolved third-party Maven runtime versions using OSV."""

import argparse
import json
import re
import time

from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen


OSV_BASE_URL = "https://api.osv.dev/v1"

DEPENDENCY_PATTERN = re.compile(
    r"^\[INFO\]\s+[| +\\-]*"
    r"([A-Za-z0-9_.-]+):"
    r"([A-Za-z0-9_.-]+):"
    r"([^:\s]+):"
    r"(?:(?:([^:\s]+)):)?"
    r"([^:\s]+):"
    r"(compile|runtime)$"
)

MODULE_PATTERN = re.compile(
    r"--- dependency:[^ ]+:tree "
    r"\(default-cli\) @ (taskmesh-[a-z]+) ---"
)


def request_json(path, payload=None):

    data = (
        json.dumps(payload).encode("utf-8")
        if payload is not None else None
    )

    request = Request(
        OSV_BASE_URL + path,
        data=data,
        headers={
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "TaskMesh-dependency-audit",
        },
        method="POST" if data is not None else "GET",
    )

    for attempt in range(3):

        try:

            with urlopen(
                request,
                timeout=45,
            ) as response:

                result = json.load(response)

            if not isinstance(result, dict):
                raise RuntimeError(
                    "Unexpected OSV response format"
                )

            return result

        except HTTPError as error:

            code = error.code

            error.close()

            if (
                code not in (429, 500, 502, 503, 504)
                or attempt == 2
            ):
                raise RuntimeError(
                    f"OSV HTTP error {code}"
                ) from None

        except (URLError, TimeoutError):

            if attempt == 2:

                raise RuntimeError(
                    "OSV network request failed"
                ) from None

        time.sleep(2 ** attempt)

    raise RuntimeError("OSV request failed")


def dependency_inventory(path):

    import hashlib
    import os
    import zipfile

    if not path.is_dir():

        raise RuntimeError(
            "Structured dependency tree directory required"
        )

    repository = Path(
        os.environ.get(
            "TASKMESH_MAVEN_REPOSITORY",
            str(Path.home() / ".m2/repository"),
        )
    ).resolve()

    if not repository.is_dir():

        raise RuntimeError(
            "Local Maven repository unavailable"
        )

    inventory = defaultdict(set)

    modules = ("common", "backend", "worker")

    declared = defaultdict(set)

    packaged = []

    wanted = set()

    def digest(data):

        return hashlib.sha256(data).hexdigest()

    for module in modules:

        tree = json.loads(
            (path / (module + ".json")).read_text()
        )

        expected = "taskmesh-" + module

        if tree.get("artifactId") != expected:

            raise RuntimeError(
                "Dependency tree module mismatch: " + module
            )

        def visit(node):

            group = node.get("groupId")
            artifact = node.get("artifactId")
            version = node.get("version")

            if not all((group, artifact, version)):

                raise RuntimeError(
                    "Incomplete Maven dependency coordinate"
                )

            if node.get("type") == "jar":

                coordinate = (
                    group + ":" + artifact,
                    version,
                )

                declared[module].add(coordinate)

                if group != "com.taskmesh":

                    inventory[coordinate].add(expected)

            for child in node.get("children") or []:

                visit(child)

        for child in tree.get("children") or []:

            visit(child)

        if module == "common":
            continue

        jar = (
            Path(module)
            / "target"
            / ("taskmesh-" + module + "-0.0.1-SNAPSHOT.jar")
        )

        if not jar.is_file():

            raise RuntimeError(
                "Packaged application unavailable: " + module
            )

        count = 0

        with zipfile.ZipFile(jar) as archive:

            for name in archive.namelist():

                if not (
                    name.startswith("BOOT-INF/lib/")
                    and name.endswith(".jar")
                ):
                    continue

                filename = Path(name).name

                sha256 = digest(archive.read(name))

                packaged.append(dict(
                    module=module,
                    filename=filename,
                    sha256=sha256,
                ))

                if filename != (
                    "taskmesh-common-0.0.1-SNAPSHOT.jar"
                ):

                    wanted.add(filename)

                count += 1

        if count == 0:

            raise RuntimeError(
                "No packaged libraries found: " + module
            )

        print(
            "[PASS] Packaged libraries discovered:",
            module,
            count,
            flush=True,
        )

    # Index local Maven artifacts by their exact filenames.
    # Coordinates come from the Maven repository layout.

    local = defaultdict(list)

    for directory, subdirectories, filenames in os.walk(
        repository
    ):

        for filename in filenames:

            if filename not in wanted:
                continue

            candidate = Path(directory) / filename

            parts = candidate.relative_to(repository).parts

            if len(parts) < 4:
                continue

            group = ".".join(parts[:-3])
            artifact = parts[-3]
            version = parts[-2]

            prefix = artifact + "-" + version

            if not (
                filename == prefix + ".jar"
                or filename.startswith(prefix + "-")
            ):
                continue

            local[filename].append(dict(
                coordinate=(
                    group + ":" + artifact,
                    version,
                ),
                sha256=digest(candidate.read_bytes()),
            ))

    reconciled = []
    unresolved = []
    additional = set()

    for entry in packaged:

        module = entry["module"]
        filename = entry["filename"]
        sha256 = entry["sha256"]

        if filename == (
            "taskmesh-common-0.0.1-SNAPSHOT.jar"
        ):

            common = (
                Path("common/target")
                / filename
            )

            verified = (
                common.is_file()
                and digest(common.read_bytes()) == sha256
            )

            if not verified:

                unresolved.append(dict(
                    entry,
                    reason="Internal common artifact mismatch",
                ))

                continue

            reconciled.append(dict(
                entry,
                internal=True,
                hashVerified=True,
            ))

            continue

        matches = set(
            item["coordinate"]
            for item in local.get(filename, [])
            if item["sha256"] == sha256
        )

        if len(matches) != 1:

            unresolved.append(dict(
                entry,
                matchingCoordinateCount=len(matches),
                localCandidates=len(
                    local.get(filename, [])
                ),
            ))

            continue

        coordinate = next(iter(matches))

        in_tree = coordinate in declared[module]

        inventory[coordinate].add(
            "taskmesh-" + module
        )

        reconciled.append(dict(
            entry,
            package=coordinate[0],
            version=coordinate[1],
            presentInStructuredTree=in_tree,
            hashVerified=True,
        ))

        if not in_tree:

            additional.add((
                module,
                coordinate[0],
                coordinate[1],
            ))

    report = dict(
        packagedLibraryCount=len(packaged),
        hashVerifiedLibraryCount=len(reconciled),
        unresolvedLibraries=unresolved,
        additionalPackagedDependencies=[
            dict(
                module=module,
                package=package,
                version=version,
            )
            for module, package, version in sorted(additional)
        ],
        reconciledLibraries=reconciled,
        completed=not unresolved,
    )

    evidence = (
        path.parent
        / "packaged-dependency-reconciliation.json"
    )

    evidence.write_text(
        json.dumps(report, indent=2) + "\n"
    )

    print(
        "Packaged libraries:",
        len(packaged),
    )

    print(
        "Hash-verified libraries:",
        len(reconciled),
    )

    print(
        "Additional packaged dependency entries:",
        len(additional),
    )

    for module, package, version in sorted(additional):

        print(
            "[ADDITIONAL]",
            module,
            package,
            version,
        )

    if unresolved:

        for entry in unresolved:

            print(
                "[UNRESOLVED]",
                entry["module"],
                entry["filename"],
            )

        raise RuntimeError(
            "Packaged dependency reconciliation incomplete"
        )

    print(
        "[PASS] Every packaged library hash verified",
        flush=True,
    )

    return [
        dict(
            package=package,
            version=version,
            modules=sorted(modules),
        )
        for (package, version), modules
        in sorted(inventory.items())
    ]


def scan(inventory):

    matches = defaultdict(set)

    # Only public package coordinates and resolved
    # versions are sent to the vulnerability service.

    for offset in range(0, len(inventory), 50):

        batch = inventory[offset:offset + 50]

        pending = [
            (
                item,
                {
                    "package": {
                        "ecosystem": "Maven",
                        "name": item["package"],
                    },
                    "version": item["version"],
                },
            )
            for item in batch
        ]

        seen_pages = set()

        while pending:

            result = request_json(
                "/querybatch",
                {
                    "queries": [
                        query
                        for item, query in pending
                    ]
                },
            )

            results = result.get("results")

            if (
                not isinstance(results, list)
                or len(results) != len(pending)
            ):

                raise RuntimeError(
                    "Incomplete OSV batch response"
                )

            next_batch = []

            for (item, query), response in zip(
                pending, results
            ):

                if not isinstance(response, dict):
                    raise RuntimeError(
                        "Invalid OSV result"
                    )

                if "error" in response:
                    raise RuntimeError(
                        "OSV returned a query error"
                    )

                key = (
                    item["package"],
                    item["version"],
                )

                for advisory in response.get(
                    "vulns", []
                ):

                    matches[key].add(
                        advisory["id"]
                    )

                page_token = response.get(
                    "next_page_token"
                )

                if page_token:

                    marker = (key, page_token)

                    if marker in seen_pages:

                        raise RuntimeError(
                            "Repeated OSV pagination token"
                        )

                    seen_pages.add(marker)

                    next_batch.append((
                        item,
                        {
                            **query,
                            "page_token": page_token,
                        },
                    ))

            pending = next_batch

        print(
            f"[PASS] Maven packages queried: "
            f"{min(offset + 50, len(inventory))}"
            f"/{len(inventory)}",
            flush=True,
        )

    ids = sorted(set().union(
        *matches.values()
    )) if matches else []

    advisories = {}

    for identifier in ids:

        record = request_json(
            "/vulns/" + quote(
                identifier,
                safe="",
            )
        )

        if record.get("id") != identifier:

            raise RuntimeError(
                "Advisory identity mismatch"
            )

        advisories[identifier] = {
            "id": identifier,
            "aliases": record.get("aliases", []),
            "summary": record.get("summary"),
            "severity": record.get("severity", []),
            "databaseSpecific": record.get(
                "database_specific", {}
            ),
            "withdrawn": record.get("withdrawn"),
            "affected": record.get("affected", []),
        }

    findings = []

    for item in inventory:

        key = (
            item["package"],
            item["version"],
        )

        relevant = [
            advisories[identifier]
            for identifier in sorted(matches[key])
            if not advisories[
                identifier
            ]["withdrawn"]
        ]

        if relevant:

            findings.append({
                **item,
                "advisories": relevant,
            })

    return findings


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--dependency-tree",
        required=True,
        type=Path,
    )

    parser.add_argument(
        "--output",
        required=True,
        type=Path,
    )

    args = parser.parse_args()

    inventory = dependency_inventory(
        args.dependency_tree
    )

    print(
        "Distinct Maven runtime versions:",
        len(inventory),
    )

    report = {
        "checkedAt": datetime.now(
            timezone.utc
        ).isoformat(),
        "source": "OSV",
        "scope": "Maven compile and runtime dependencies",
        "dependencyCount": len(inventory),
        "dependencies": inventory,
        "completed": False,
    }

    try:

        findings = scan(inventory)

        report.update({
            "completed": True,
            "affectedDependencyCount": len(findings),
            "advisoryCount": len({
                advisory["id"]
                for item in findings
                for advisory in item["advisories"]
            }),
            "findings": findings,
        })

    except Exception as error:

        report["errorType"] = type(error).__name__

        args.output.write_text(
            json.dumps(report, indent=2) + "\n"
        )

        raise

    args.output.write_text(
        json.dumps(report, indent=2) + "\n"
    )

    print(
        "Affected dependency versions:",
        report["affectedDependencyCount"],
    )

    print(
        "Distinct advisory IDs:",
        report["advisoryCount"],
    )

    for finding in findings:

        print(
            "[FINDING]",
            finding["package"],
            finding["version"],
            ",".join(
                advisory["id"]
                for advisory in finding["advisories"]
            ),
        )

    print("[PASS] Maven vulnerability queries completed")


if __name__ == "__main__":
    main()
