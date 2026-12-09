#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare the two Native Auto delivery modes on PBBS v2 integer radix sort."""

import argparse
import csv
from concurrent.futures import ThreadPoolExecutor
from fractions import Fraction
import json
from math import comb, isfinite, sqrt
import os
from pathlib import Path
import random
import statistics
import subprocess
import tempfile

import run as pbbs

MODES = ("NATIVE_AUTO_RESIDENT", "RAPID_NATIVE_AUTO")
WORKLOAD = Path("benchmarks/integerSort/parallelRadixSort")
DATASET = "randomSeq_10M_int"
DATA_DIR = Path("testData/sequenceData/data")


def run(command, *, cwd=None, env=None, log=None):
    if log is None:
        return pbbs.processes.run(
            command, cwd=cwd, env=env, text=True, stdout=subprocess.PIPE, check=True, timeout=180
        ).stdout
    with log.open("w") as stream:
        pbbs.processes.run(
            command,
            cwd=cwd,
            env=env,
            stdout=stream,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=480,
        )


def compile_mode(root, scratch, output, mode, compiler):
    source = pbbs.snapshot.build_copy(pbbs.snapshot.VENDOR, scratch / mode)
    pbbs.configure_checkout(source, root, compiler)
    pbbs.select_backend(source, "oox", pbbs.NATIVE_ACTIVATION[mode])
    env = dict(os.environ, EIGEN="1", EIGEN_MODE="EIGEN_RAPID_AUTO")
    run(
        ["make", "CCFLAGS=-O2 -std=c++20 -DNDEBUG -I ."],
        cwd=source / WORKLOAD,
        env=env,
        log=output / f"build-{mode}.log",
    )
    return source


def timings(stdout, rounds):
    values = [
        float(line.split(":", 1)[1])
        for line in stdout.splitlines()
        if line.startswith("Parlay time:")
    ]
    if len(values) != rounds or not all(isfinite(x) and x > 0 for x in values):
        raise ValueError(f"expected {rounds} positive PBBS times, got {values}")
    return values


def run_blocks(args, input_file, binaries, checkers, scratch):
    randomizer = random.Random(args.seed)
    by_worker = {}
    with (args.output / "pairs.csv").open("x", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(
            [
                "workers",
                "block",
                "position",
                "mode",
                "median_seconds",
                *(f"round_{index + 1}_seconds" for index in range(args.rounds)),
            ]
        )
        for workers in args.workers:
            env = dict(
                os.environ,
                BENCH_NUM_THREADS=str(workers),
                OOX_RAPID_RESIDENT_LIMIT=str(args.resident_limit),
                OOX_RAPID_AUTOCALIBRATE="0",
                LC_ALL="C",
            )
            prefix = ["taskset", "-c", args.cpu_set]
            answer = scratch / "answer"
            for mode in MODES:
                run(
                    prefix
                    + [
                        str(binaries[mode]),
                        "-r",
                        "1",
                        "-b",
                        "24",
                        "-o",
                        str(answer),
                        str(input_file),
                    ],
                    env=env,
                    log=args.output / f"correctness-{workers}-{mode}.log",
                )
                run(
                    prefix + [str(checkers[mode]), str(input_file), str(answer)],
                    env=env,
                    log=args.output / f"checker-{workers}-{mode}.log",
                )
                answer.unlink()
            medians = {}
            for block in range(1, args.blocks + 1):
                if block % 2:
                    order = randomizer.sample(MODES, len(MODES))
                else:
                    order.reverse()
                for position, mode in enumerate(order):
                    stdout = run(
                        prefix
                        + [
                            str(binaries[mode]),
                            "-r",
                            str(args.rounds),
                            "-b",
                            "24",
                            str(input_file),
                        ],
                        env=env,
                    )
                    samples = timings(stdout, args.rounds)
                    center = statistics.median(samples)
                    medians[block, mode] = center
                    writer.writerow([workers, block, position, mode, center, *samples])
                    stream.flush()
                if block % 4 == 0:
                    print(
                        f"PBBS v2 integer radix sort P={workers}: block {block}/{args.blocks}",
                        flush=True,
                    )
            by_worker[workers] = mirrored_savings(medians, args.blocks)
    return by_worker


def mirrored_savings(medians, blocks):
    # Each pair reverses execution order. Give both orders equal weight in log space.
    base, rapid = MODES
    savings = []
    for block in range(1, blocks + 1, 2):
        numerator = medians[block, rapid] * medians[block + 1, rapid]
        denominator = medians[block, base] * medians[block + 1, base]
        savings.append(100 * (1 - sqrt(numerator / denominator)))
    return sorted(savings)


def median_interval(savings, alpha):
    # The two-sided sign interval excludes k samples at each end.
    n = len(savings)
    tail = 0
    bounds = ("", "")
    for k in range(n // 2):
        tail += comb(n, k)
        if Fraction(2 * tail, 2**n) > alpha:
            break
        bounds = savings[k], savings[-k - 1]
    return bounds


def summarize(output, comparisons):
    levels = (("90", Fraction(1, 10)), ("95", Fraction(1, 20)), ("99.9", Fraction(1, 1000)))
    with (output / "summary.csv").open("x", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(
            [
                "workers",
                "mirrors",
                "median_saved_pct",
                *(f"{level}_{end}" for level, _ in levels for end in ("lo", "hi")),
            ]
        )
        for workers, savings in comparisons.items():
            n = len(savings)
            intervals = []
            for _, alpha in levels:
                intervals.extend(median_interval(savings, alpha / len(comparisons)))
            writer.writerow([workers, n, statistics.median(savings), *intervals])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cpu-set", required=True, help="CPU list passed to taskset")
    parser.add_argument("--workers", type=int, nargs="+", default=[4, 8])
    parser.add_argument("--resident-limit", type=int, default=4)
    parser.add_argument("--blocks", type=int, default=32)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--compiler", default="g++")
    parser.add_argument("--seed", type=int, default=20261209)
    args = parser.parse_args()
    if args.blocks < 2 or args.blocks % 2 or args.rounds < 1:
        parser.error("use an even block count of at least two and at least one PBBS round")
    if len(set(args.workers)) != len(args.workers) or not 1 <= args.resident_limit <= min(
        args.workers
    ):
        parser.error("use distinct worker counts at least as large as the resident limit")
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    root = Path(__file__).resolve().parents[2]
    with tempfile.TemporaryDirectory(prefix="pbbs-native-pair-") as directory:
        scratch = Path(directory)
        with ThreadPoolExecutor(max_workers=len(MODES)) as executor:
            builds = {
                mode: executor.submit(compile_mode, root, scratch, args.output, mode, args.compiler)
                for mode in MODES
            }
            sources = {mode: build.result() for mode, build in builds.items()}
        input_directory = sources[MODES[0]] / DATA_DIR
        generator_env = dict(
            os.environ,
            EIGEN="1",
            EIGEN_MODE="EIGEN_RAPID_AUTO",
            BENCH_NUM_THREADS=str(args.resident_limit),
            OOX_RAPID_RESIDENT_LIMIT=str(args.resident_limit),
            OOX_RAPID_AUTOCALIBRATE="0",
        )
        run(
            ["taskset", "-c", args.cpu_set, "make", DATASET],
            cwd=input_directory,
            env=generator_env,
            log=args.output / "dataset.log",
        )
        input_file = input_directory / DATASET
        binaries = {mode: source / WORKLOAD / "isort" for mode, source in sources.items()}
        checkers = {
            mode: source / "benchmarks/integerSort/bench/isortCheck"
            for mode, source in sources.items()
        }
        metadata = {k: v for k, v in vars(args).items() if k != "output"}
        quota = Path("/sys/fs/cgroup/cpu.max")
        metadata.update(
            workload=str(WORKLOAD),
            dataset=DATASET,
            key_bits=24,
            revision=run(["git", "rev-parse", "HEAD"], cwd=root).strip(),
            pbbs_revision=pbbs.COMMIT,
            compiler_version=run([args.compiler, "--version"]).splitlines()[0],
            cpu_max=quota.read_text().strip() if quota.is_file() else None,
        )
        metadata["dataset_sha256"] = pbbs.snapshot.digest(input_file)
        metadata["binaries_sha256"] = {
            mode: pbbs.snapshot.digest(path) for mode, path in binaries.items()
        }
        (args.output / "manifest.json").write_text(json.dumps(metadata, indent=2) + "\n")
        summarize(args.output, run_blocks(args, input_file, binaries, checkers, scratch))


if __name__ == "__main__":
    main()
