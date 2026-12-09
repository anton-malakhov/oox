#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Export checked, uninstrumented process summaries from the study archive."""

import argparse
import csv
import gzip
import io
import json
from pathlib import Path

CAMPAIGN = "round3-20261208"
DESIGN_FIELDS = (
    "id",
    "workers",
    "blocks",
    "mirrored",
    "seed",
    "cpu_list",
    "cpu_max",
    "cpuset",
    "affinity",
    "minimum_ms",
    "grid",
    "call_count",
    "resident_controls",
    "sha256",
)
SUMMARY_FILES = (
    "static-four-combo-micro.csv",
    "four-smallest-cells.csv",
    "four-smallest-p4-holdout-cells.csv",
    "historical-refresh-arithmetic-summary.csv",
    "static-external-yield-transfer.csv",
    "transport-wait-contrasts.csv",
    "transport-crossover-refined-pairs.csv",
    "four-isolated-app-timing-summary.json",
)
COLUMNS = (
    "experiment",
    "process",
    "utc",
    "workers",
    "block",
    "position",
    "mode",
    "case",
    "calls",
    "wall_ns",
    "wall_unit",
    "cpu_ns",
    "p95_window_ns",
)


def p95_window(case, data):
    windows = case.get("windows_ns", data.get("windows_ns"))
    if not windows or case["calls"] != 1000 * len(windows):
        return ""
    return sorted(windows)[(95 * len(windows) + 99) // 100 - 1]


def export(campaign_root, output):
    campaign = campaign_root / "runs" / CAMPAIGN
    with (campaign / "MEASUREMENTS.csv").open(newline="") as stream:
        index = [row for row in csv.DictReader(stream) if row["measurement"] == "clean"]
    cases, processes = 0, 0
    designs = {}
    output.mkdir(parents=True, exist_ok=True)
    with gzip.GzipFile(output / "measurements.csv.gz", "w", mtime=0) as packed:
        with io.TextIOWrapper(packed, encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(COLUMNS)
            for row in index:
                name = row["experiment"]
                if name != Path(name).name:
                    raise ValueError(f"invalid experiment name {name!r}")
                folder = campaign_root / "runs" / name
                manifest = json.loads((folder / "manifest.json").read_text())
                design = {key: manifest[key] for key in DESIGN_FIELDS if key in manifest}
                count = 0
                for path in sorted(folder.glob("*.result.json")):
                    receipt = json.loads(path.read_text())
                    if not receipt["success"]:
                        continue
                    data = receipt["data"]
                    if (
                        receipt["experiment"] != name
                        or data.get("instrumented", False)
                        or receipt["binary_sha256"] != manifest["sha256"][receipt["mode"]]
                    ):
                        raise ValueError(f"unexpected benchmark receipt {path}")
                    for case in data["cases"]:
                        writer.writerow(
                            [
                                name,
                                receipt["id"],
                                receipt["time_utc"],
                                receipt["workers"],
                                receipt["block"],
                                receipt["order"],
                                receipt["mode"],
                                case["case"],
                                case["calls"],
                                case["ns"],
                                receipt["wall_time_unit"],
                                case.get("cpu_ns", ""),
                                p95_window(case, data),
                            ]
                        )
                        cases += 1
                    count += 1
                if count != int(row["passed"]):
                    raise ValueError(f"process inventory differs for {name}: {count}")
                design["verified_processes"] = count
                design["planned_processes"] = int(row["planned_processes"])
                design["status"] = row["status"]
                designs[name] = design
                processes += count
    with (output / "manifest.json").open("w") as stream:
        json.dump(
            {
                "study": CAMPAIGN,
                "processes": processes,
                "observations": cases,
                "experiments": designs,
            },
            stream,
            indent=2,
            sort_keys=True,
        )
        stream.write("\n")
    for filename in SUMMARY_FILES:
        (output / filename).write_text((campaign / "analysis" / filename).read_text())
    print(f"{processes:,} clean processes, {cases:,} observations, {len(designs)} experiments")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive_root", type=Path, help="directory with the unpacked study")
    parser.add_argument("--output", type=Path, default=Path(__file__).parent)
    args = parser.parse_args()
    export(args.archive_root, args.output)
