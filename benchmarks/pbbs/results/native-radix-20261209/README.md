# Paired Native Auto on PBBS radix sort

This run used the vendored PBBS `parallelRadixSort` on 10 million keys from
`randomSeq_10M_int`. Both launch modes passed the original `isortCheck` at each
worker count. Each of the 32 blocks per worker count used two fresh processes
and the stock one-second warmup. The analysis pairs adjacent reversed blocks
and uses the median of three sort times per process.

See `manifest.json` for the CPU placement, quota, input hash, compiler, and
binary hashes. The 8-worker pool ran on the same four-CPU budget as the
4-worker pool. `pairs.csv` retains all three timed rounds per process.
`summary.csv` reports the savings and simultaneous intervals across the two
worker counts. Reproduce the run with the command in [the PBBS README](../../README.md).
