# SOFIA Standardized Use Cases and Benchmarks

This directory contains executable implementations of the five domain-specific federated service use cases alongside the reproducible benchmarking harnesses for SOFIA.

---

## Use Cases Overview

### 1. Municipal Water Quality Monitoring (`water_quality.erl`)
* **Domain Context:** Real-time water potability and pH monitoring across municipal distribution zones.
* **Pipeline Stages Executed (`benchmark_usecases.erl`):**
  * `sofia_rate_limiter` -> `sofia_config:get` -> `sofia_gateway` (`sofia_registry` + mailbox check + tuple translation + `sofia_breaker`) -> worker.
  * Target SLA: `< 500 us` (256 B payload).

### 2. Industrial Carbon Traceability & Auditing (`carbon_traceability.erl`)
* **Domain Context:** Carbon emissions reporting and steel mill clearances.
* **Pipeline Stages Executed (`benchmark_usecases.erl`):**
  * `sofia_transformer` -> `sofia_router` (`O(1)` ETS EWMA ranking + `> 500` tons routing rule) -> `sofia_breaker` -> auditor worker.
  * Target SLA: `< 750 us` (512 B payload).

### 3. Healthcare Outcome Verification (`healthcare_outcome.erl`)
* **Domain Context:** Inter-clinic patient transfers and treatment log coordination without distributed database locks.
* **Pipeline Stages Executed (`benchmark_usecases.erl`):**
  * 2-step `sofia_saga` with persistent Mnesia Write-Ahead Log (WAL) and reverse-order compensating rollbacks on failure.
  * Target SLA: `< 1,200 us` (1,024 B payload).

### 4. Higher Education Credentials (`education_credentials.erl`)
* **Domain Context:** Verifying academic credentials across autonomous university registries.
* **Pipeline Stages Executed (`benchmark_usecases.erl`):**
  * `sofia_registry:discover_by_metadata/2` -> `sofia_breaker` -> verifier worker (with process-monitor auto-eviction).
  * Target SLA: `< 400 us` (384 B payload).

### 5. Healthcare and Finance Portal Interconnection (`portal_interconnection.erl`)
* **Domain Context:** Integrating patient checkout and billing with payment processors.
* **Pipeline Stages Executed (`benchmark_usecases.erl`):**
  * Full composite pipeline: `sofia_rate_limiter` -> `sofia_auth` -> `sofia_contract` -> `sofia_transformer` -> `sofia_router` (`O(1)` EWMA) -> `sofia_breaker` -> 2-step `sofia_saga` -> `sofia_tracer`.
  * Target SLA: `< 1,500 us` (2,048 B payload).

---

## Executing the Use Cases

All use cases are registered under the integration test suite and can be executed via EUnit (39 tests total):

```bash
rebar3 eunit
```

You can also run the use cases interactively:

```erlang
$ rebar3 shell
1> usecases_runner:run().
```

---

## Benchmarking and Comparative Verification

Every benchmark script writes machine-readable JSON logs to `benchmarks/results/`. The table generator (`benchmarks/generate_paper_tables.py`) consumes those logs directly to enforce 100% numeric parity with the manuscript tables.

### 1. Interactive Erlang Shell (`sofia_bench` & `benchmark_usecases`)
```erlang
$ rebar3 shell
1> sofia_bench:run_all_json().          %% micro-benchmarks, fault/resource, ablation, scalability matrix
2> sofia_bench:run_micro_ci().          %% statistical micro-benchmarks (K=10) + live Redis/Consul + Saga N=2..32
3> sofia_bench:run_fault_and_resource(). %% actor memory, 10k delta, restart, supervisor recovery, breaker fast-fail
4> sofia_bench:run_ablation().          %% 10-stage measured cumulative pipeline ablation (Stages 0..9, K=10)
5> sofia_bench:run_scalability_matrix(). %% clients (1..1024), services (10..5000), spans (0..20000)
6> benchmark_usecases:run(full).        %% 5 use cases, 100,000 samples each, 8 workers, K=10
```

Quick smoke-test modes are also available via `benchmark_usecases:run(quick)`, `sofia_bench:run_ablation(200, 3)`, and `sofia_bench:run_scalability_matrix(quick)`.

### 2. Master Reproducibility Suite (`run_reproducibility_suite.sh`)
Executes EUnit tests, all Erlang benchmark suites, multi-node cluster scalability (`M = 1..5`), and LaTeX table generation. Pass `--with-docker` to also execute the wired Envoy + Consul + Redis composite stack and the same-BEAM CloudI comparison:
```bash
bash usecases/run_reproducibility_suite.sh
bash usecases/run_reproducibility_suite.sh --with-docker
```

### 3. Multi-Node Cluster Scalability (`run_cluster_scalability.sh`)
Launches `M = 1..5` separate distributed BEAM nodes with distinct Mnesia directories and gateway ports, measuring cross-node discovery, remote-safe QoS routing, LWW config broadcast, aggregate throughput, and per-node BEAM memory:
```bash
bash usecases/run_cluster_scalability.sh 5
```
Output: `benchmarks/results/cluster_scalability.json`.

### 4. Wired Competing Architecture & SOFIA HTTP-Ingress (`competing_stack/`)
Deploys an uncapped Docker Compose stack wiring **Envoy v1.29.1** (`--concurrency 8`), **Consul v1.18.1**, **Redis v7.2.4**, and a multi-threaded HTTP backend (`backend_service.py`) mirroring the 6-stage Healthcare & Finance composite workflow across **8 concurrent Python worker clients** with an exact **2,048 B** JSON payload. Both client and server sockets enable `TCP_NODELAY` to avoid artificial delayed-ACK penalties. Custom host ports can be supplied via environment variables (`REDIS_HOST_PORT`, `CONSUL_HOST_PORT`, `ENVOY_HOST_PORT`, `ENVOY_ADMIN_PORT`):
```bash
REDIS_HOST_PORT=16379 CONSUL_HOST_PORT=18500 ENVOY_HOST_PORT=11000 ENVOY_ADMIN_PORT=19901 \
    bash usecases/competing_stack/run_competing_stack_bench.sh 1000 10 8
```
Output: `benchmarks/results/competing_stack_results.json` (includes `docker stats --no-stream` container RSS memory).

For apples-to-apples HTTP-to-HTTP parity, `run_sofia_http_bench.sh` launches SOFIA's Cowboy HTTP-ingress gateway (`sofia_http_bench_server.erl`, uncapped CPUs, all 8 governance stages) and drives it with the identical 8-worker Python client and exact 2,048 B payload (`bench_sofia_http.py`):
```bash
bash usecases/competing_stack/run_sofia_http_bench.sh 1000 10 8
```
Output: `benchmarks/results/sofia_http_results.json`.

### 5. Same-BEAM CloudI Comparison (`cloudi_benchmark/`)
Builds an Ubuntu 24.04 container with **CloudI v2.0.7** (Erlang-only build) and executes both `cloudi_bench_service:run_bench/2` and `sofia_bench:run_same_beam_echo/2` inside the exact same container and BEAM VM:
```bash
bash usecases/cloudi_benchmark/run_cloudi_bench.sh 5000 10
```
Output: `benchmarks/results/cloudi_comparison.json`. See [cloudi_benchmark/README.md](cloudi_benchmark/README.md) for details.

### 6. Strict Table Generation (`benchmarks/generate_paper_tables.py`)
Generates all LaTeX tables directly from `benchmarks/results/*.json` and exits non-zero if any required JSON artifact is missing:
```bash
python3 benchmarks/generate_paper_tables.py --strict
```

### 7. Convenience Makefile (`Makefile`)
```bash
cd usecases
make test            # Runs EUnit test suite
make bench           # Runs subsystem micro-benchmarks
make ablation        # Runs 10-stage cumulative pipeline ablation
make scalability     # Runs client, service, and EWMA span scalability matrix
make usecases        # Runs 5 standardized use cases and pipeline benchmarks
make cluster         # Runs 2-node clustered deployment benchmark
make cluster-scale   # Runs 1..5 node cluster scalability benchmark
make competing-stack # Runs wired Envoy + Consul + Redis composite stack
make cloudi          # Runs same-BEAM CloudI v2.0.7 vs. SOFIA comparison
make tables          # Runs strict JSON-to-LaTeX table generator
make check           # Runs tests, micro-benchmarks, use cases, and 2-node cluster check
```

### 8. Legacy Host / Convenience SOTA Scripts
The earlier single-command helper scripts (`run_sota_benchmarks.sh` and `run_sota_benchmarks_docker.sh`) remain available for quick ad-hoc Redis/Consul checks. For full manuscript reproducibility, use `usecases/run_reproducibility_suite.sh --with-docker` together with `benchmarks/generate_paper_tables.py --strict`, which captures all JSON logs and generates the tables directly from measured Linux/Docker runs.
