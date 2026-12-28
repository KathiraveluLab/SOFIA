# CloudI Same-BEAM Head-to-Head Benchmark

This directory provides a reproducible Docker-based harness to benchmark **CloudI** (internal Erlang service execution) against **SOFIA** on the exact same Erlang/OTP runtime and host hardware.

## What Is Measured
- Cold-boot initialization latency (ms)
- Total BEAM memory footprint (MB)
- Service discovery + internal request-reply latency across `K = 10` runs (Mean, Run StdDev, 95% CI, P50, P99, P99.9, Max)
- Concurrent client throughput (`1, 4, 16, 64, 256` concurrent client processes)

## Running
```bash
bash usecases/cloudi_benchmark/run_cloudi_bench.sh 5000 10
```

Output is written to `benchmarks/results/cloudi_comparison.json`, which `benchmarks/generate_paper_tables.py` consumes directly when updating `_paper/generated_tables/`.
