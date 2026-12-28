# SOFIA: Service-Oriented Federated Interoperability Architecture

SOFIA is a lightweight, Erlang/OTP-based framework designed for building scalable, fault-tolerant, and distributed service-oriented systems. Unlike traditional Service-Oriented Architecture (SOA), which relies on centralized Enterprise Service Buses (ESB), heavy orchestration engines, or per-pod out-of-process sidecar proxies, SOFIA embeds service governance and federated peer-to-peer interoperability directly inside the BEAM virtual machine under a single supervision tree (`sofia_sup`).

## Core Features

- **Federated Service Registry (`sofia_registry`)**: Decentralized service registration and discovery using scoped Erlang process groups (`pg`), augmented with attribute-based metadata filtering and self-healing process monitors.
- **Stateful Circuit Breaker (`sofia_breaker`)**: Lock-free, Erlang Term Storage (ETS)-backed circuit breaker with closed/open/half-open state transitions protecting distributed calls from cascading failures.
- **Federated Configuration Sync (`sofia_config`)**: Replicated local ETS configuration cache synchronized across cluster peers via Last-Write-Wins (LWW) cluster RPCs with `nodeup` reconciliation.
- **Edge Protocol Gateway (`sofia_gateway`, `sofia_http_handler`)**: Embedded Cowboy HTTP server providing `/health`, `/metrics`, and `/api/v1/service/:service_name` endpoints alongside protocol translation from external JSON maps to native Erlang message tuples.
- **Cryptographic Ingress Auth (`sofia_auth`)**: Per-client HMAC-SHA256 signature verification with replay-window enforcement backed by replicated Mnesia secret storage.
- **Distributed SLA Rate Limiter (`sofia_rate_limiter`)**: Per-client token-bucket admission control executed as atomic read-refill-deduct-write Mnesia transactions across peer nodes.
- **Contract Validation & OpenAPI Export (`sofia_contract`)**: In-process schema validation prior to actor dispatch, with on-demand OpenAPI 3.0 specification export from the registered contract map.
- **QoS-Aware & Content-Based Router (`sofia_router`)**: Sidecar-less routing with remote-safe mailbox inspection (`sofia_router:get_mailbox_len/1`) that ranks healthy candidate endpoints lexicographically by circuit breaker state, mailbox queue depth, and `O(1)` lock-free ETS EWMA invocation latency (`sofia_qos_ewma`), while supporting caller-defined content-based rules.
- **Data Transformer (`sofia_transformer`)**: Lock-free schema mapping and normalization of message parameters directly in the calling process context.
- **Saga Orchestrator (`sofia_saga`)**: Fault-tolerant distributed transaction coordinator with a persistent Mnesia Write-Ahead Log (WAL), reverse-order compensating rollbacks, and automated crash recovery.
- **Distributed Tracing Engine (`sofia_tracer`)**: Microsecond span propagation with adaptive head-based sampling (rate- and memory-bounded) decoupled from an `O(1)` lock-free ETS EWMA latency cache (`sofia_qos_ewma`) that continues updating even when span persistence is throttled.
- **Dead-Letter Queue Audit Store (`sofia_dlq`)**: Persistent Mnesia audit table capturing rejected requests (rate limits, authentication failures, schema errors, overloads) with configurable TTL expiration and entry-count auto-pruning.
- **Minimal Overhead**: Ten supervised actor workers, one behavior template (`sofia_service_skeleton`), and two helper modules inside the BEAM VM without centralized brokers or external sidecar daemons.

## Self-Describing Federated Services

SOFIA supports self-describing services, offering an in-process alternative to separately maintained Interface Definition Languages (IDLs). Service providers register contract maps alongside their process identifier and optional attribute metadata in `sofia_registry`. Client stubs retrieve these contracts and validate request payloads locally prior to invocation, while the gateway derives OpenAPI 3.0 JSON specifications on demand:

```mermaid
sequenceDiagram
    participant Developer as Service Provider
    participant Registry as sofia_registry
    participant Client as Service Consumer

    Developer->>Registry: register_service(calc_service, Pid, ContractMap, Metadata)
    Note over Registry: Stores contract & metadata
    Client->>Registry: get_contract(calc_service)
    Registry-->>Client: returns ContractMap
    Client->>Client: Validate request schema locally
    Client->>Developer: Safe Invocation
```

## Building and Compiling

To compile the SOFIA application, ensure you have Erlang/OTP 27 and `rebar3` installed. Run from the repository root:

```bash
rebar3 compile
```

## Running Unit and Integration Tests

SOFIA uses EUnit to validate core modules, integration flows (including HTTP gateway auth, rate limiting, DLQ pruning, Saga WAL recovery, `O(1)` EWMA telemetry, and remote-safe mailbox inspection), and enterprise patterns (35 tests):

```bash
rebar3 eunit
```

## Reproducing Evaluation Results

SOFIA includes a reproducible evaluation suite covering statistical micro-benchmarks, concurrent use-case latency distributions, a 10-stage independently measured pipeline ablation, multi-dimensional scalability (clients, services, stored spans, and 1--5 distributed nodes), a wired Envoy + Consul + Redis composite stack, and a same-BEAM head-to-head CloudI comparison. Raw JSON outputs are stored under `benchmarks/results/`, and LaTeX manuscript tables are generated directly from those JSON files via `benchmarks/generate_paper_tables.py`.

For a complete setup guide and runner details, see [usecases/README.md](usecases/README.md).

### Benchmark Execution Options

1. **Option A: Interactive Erlang Shell**
   ```bash
   rebar3 shell
   ```
   ```erlang
   1> sofia_bench:run_all_json().          %% micro-benchmarks, fault/resource, ablation, scalability matrix
   2> sofia_bench:run_ablation().          %% 10-stage cumulative pipeline ablation (K=10)
   3> sofia_bench:run_scalability_matrix(). %% client, service, and EWMA span scaling
   4> benchmark_usecases:run(full).        %% 5 use cases, 100,000 samples each, 8 workers
   ```

2. **Option B: Master Reproducibility Suite**
   ```bash
   bash usecases/run_reproducibility_suite.sh               # EUnit + Erlang suites + 1..5 node cluster + tables
   bash usecases/run_reproducibility_suite.sh --with-docker # Also runs Envoy+Consul+Redis and CloudI suites
   ```

3. **Option C: Strict JSON-to-LaTeX Table Parity Check**
   ```bash
   python3 benchmarks/generate_paper_tables.py --strict
   ```

4. **Option D: Convenience Makefile (`usecases/Makefile`)**
   ```bash
   cd usecases
   make test            # Runs EUnit test suite (35 tests)
   make bench           # Runs subsystem micro-benchmarks
   make ablation        # Runs 10-stage measured cumulative pipeline ablation
   make scalability     # Runs client, service, and span EWMA scalability matrix
   make usecases        # Runs 5 standardized use cases and pipeline benchmarks
   make cluster         # Runs 2-node clustered deployment benchmark
   make cluster-scale   # Runs 1..5 node distributed cluster scalability benchmark
   make competing-stack # Runs wired Envoy + Consul + Redis Docker Compose stack
   make cloudi          # Runs same-BEAM CloudI v2.0.7 vs. SOFIA comparison
   make tables          # Regenerates paper tables strictly from benchmarks/results/*.json
   make check           # Runs unit tests, micro-benchmarks, use cases, and 2-node cluster check
   ```

## Guides and Documentation

For walkthroughs and domain integrations, see:
- [Tutorial Series (tutorial/index.md)](tutorial/index.md): Modular step-by-step instructions on setting up local multi-node clusters, registering services, and implementing patterns.
- [Standardized Runnable Use Cases & Benchmarks (usecases/README.md)](usecases/README.md): Executable implementations of the five domain use cases plus competing-stack, CloudI, and scalability harnesses.
- [CloudI Same-BEAM Benchmark (usecases/cloudi_benchmark/README.md)](usecases/cloudi_benchmark/README.md): Docker-based CloudI v2.0.7 vs. SOFIA comparison on the same BEAM runtime.
- [Verifiable Use Cases (Usecases.md)](Usecases.md): Templates for water quality monitoring, industrial carbon tracking, and clinic referrals using SOFIA.
