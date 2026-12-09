# Rapid Start benchmark results, 2026-12-09

The archived comparison uses base revision
ea5ba713b6fbe705c25a770bfce201cc05077577. The combined optimization was measured
by applying a standalone patch with SHA-256
33d6718f60f409c00c5ca65abc1682e82d3333a221538d403d88d4a643ffaac8.
These are the measured images, before the later PR integration and viewer
split. The manifest identifies the binary hash of every arm.

The Xeon Platinum 8370C guest allowed CPUs 0–4 and had a four-CPU cgroup
quota. The principal comparison bound processes to CPUs 0–3. The extended
four-worker check used CPUs 0–3 and 1–4 in separate cells. At eight workers
the pool still shared the four-CPU budget. See the manifest for actual
placements and resident limits.

The tables report median paired savings and confidence intervals at 90%,
95%, and 99.9%. Adjacent blocks use a random order and its reverse. One
mirror is the statistical unit. Separate analysis tables define their own
families of comparisons. Repeated calls within one process are samples of
one process outcome.

- `static-four-combo-micro.csv` measures the exact combined patch at 100,000 calls.
- `four-smallest-cells.csv` and `four-smallest-p4-holdout-cells.csv` measure the
  isolated terminal path at 1,000 and 300,000 calls, with separate A/A controls.
- `historical-refresh-arithmetic-summary.csv` compares the six Arithmetic shapes
  at 64 or 128 iterations, grain 2, including original Rapid Start and TBB.
- `static-external-yield-transfer.csv` includes both ordinary Static and stock
  Rapid Native Static comparisons at two CPU placements.
- `transport-wait-contrasts.csv` and `transport-crossover-refined-pairs.csv` hold
  the policy and physical owners fixed while changing delivery and waiting.
- `four-isolated-app-timing-summary.json` reports the separate application guards.

`measurements.csv.gz` contains the clean per-process observations, preserving
block, order, arm, case timing, units, and calls. CPU and window p95 fields
are present for drivers that record them. Window p95 covers whole windows of
1,000 calls. The manifest covers 169,520 clean processes and 338,272 observations, including the earlier processes in the continued series. It records incomplete allocations and retained counts.
The original stdout bytes and marked traces are kept in the full study archive.

Rebuild the compact data by running
`python3 export_measurements.py /path/to/unpacked/study --output /path/to/output`.

## Reproduce the tiny stream

From the repository root, build the opt-in paired driver in Release. The
benchmark tail and historical shape controls have separate probe targets.

~~~sh
cmake -S . -B build-rapid -DCMAKE_BUILD_TYPE=Release \
  -DOOX_BUILD_BENCHMARKS=ON -DOOX_BUILD_SCHEDULER_EVALS=ON \
  -DOOX_SCHEDULER_TRACE_TOOLS=ON -DOOX_SCHEDULER_EVAL_STATS=OFF \
  -DOOX_SCHEDULER_EVAL_PAPI=OFF -DOOX_EXCEPTIONS_ENABLED=OFF
cmake --build build-rapid --target measure_native_stream
BENCH_NUM_THREADS=4 OOX_RAPID_RESIDENT_LIMIT=4 OOX_RAPID_AUTOCALIBRATE=0 \
  taskset -c 0-3 build-rapid/benchmarks/scheduler_eval/NATIVE_AUTO \
  --grid-size 0 --call-count 300000
~~~

Grid 0 uses four iterations with grain 1, grid 1 uses eight iterations with
grain 2, and grid 2 is the three-iteration guard. Set the call count to
1,000 for the short episode. The driver reports CPU time and window times
in addition to complete elapsed time. Its oracle runs outside timing. For
the ordinary resident launch with the same Auto policy, run the same image
with executable basename `ORDINARY_AUTO`. Use fresh processes and matching
worker, placement, and resident controls for each arm.
