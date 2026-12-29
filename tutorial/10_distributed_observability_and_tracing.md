# Chapter 10: Distributed Observability and Tracing

This chapter explains how to monitor, debug, and trace asynchronous service calls across SOFIA boundaries using the built-in **Distributed Tracing Service** (`sofia_tracer`).

---

## 1. Trace Context and Spans

SOFIA implements a lightweight, OpenTelemetry-compliant tracing model based on **Trace Contexts** and **Spans**:
- **Trace ID**: A globally unique identifier (64-bit random hex binary) representing a single end-to-end execution flow.
- **Span ID**: A unique identifier representing a single unit of work (e.g. execution of a specific service in a chain).
- **Parent Span ID**: Links a span to its caller or predecessor, allowing reconstruction of parallel call trees.

---

## 2. The Tracing Service (`sofia_tracer`)

The tracing service runs as a permanent OTP worker process. It maintains a high-performance, concurrent ETS table (`sofia_spans`) to record and query trace metrics.

### Key API Functions:
- `sofia_tracer:generate_id/0`: Generates a unique 64-bit hexadecimal ID.
- `sofia_tracer:start_span(TraceId, SpanName, ParentSpanId)`: Registers the start of a span, recording the microseconds epoch.
- `sofia_tracer:end_span(TraceId, SpanId)`: Marks the completion of a span and calculates the elapsed duration in microseconds.
- `sofia_tracer:get_trace(TraceId)`: Retrieves all spans associated with a trace, sorted chronologically.

---

## 3. Tracing Service Function Chains (SFC)

When a chain is executed through `sofia_orchestrator`, the orchestrator automatically generates a `TraceId` (if not explicitly passed) and traces each step.

```erlang
Chain = [auth_step, validate_step],
{ok, Result, TraceId} = sofia_orchestrator:execute_sfc(Chain, [start], #{}),

%% Retrieve the generated spans
Spans = sofia_tracer:get_trace(TraceId),
lists:foreach(fun(Span) ->
    io:format("Span: ~p, Duration: ~p microseconds~n", 
              [maps:get(name, Span), maps:get(duration, Span)])
end, Spans).
```

---

## 4. Tracing Parallel Workflows

For Directed Hypergraph Workflows, branches can execute in parallel. The orchestrator propagates the parent span context from one node to its destinations. This allows the tracer to record concurrent executions with correct hierarchy parent mappings.

```erlang
%% Execute workflow
{ok, CompletedNodes, TraceId} = sofia_orchestrator:execute_workflow(Workflow, step_a, [start]),

%% Get parallel execution tree
Spans = sofia_tracer:get_trace(TraceId),
io:format("Call Graph: ~p~n", [Spans]).

---

## 5. Dynamic Telemetry Sampling & Memory Profiling

Under continuous high-throughput production operations, storing telemetry spans introduces a deterministic memory overhead. 

### Memory Footprint Under Adaptive Sampling
Unpruned Mnesia span storage grows linearly with the number of recorded spans. In the repository's measured scalability run (`benchmarks/results/scalability_results.json`), adaptive head-based sampling caps the span table at **8.93 MB** across `0` to `20,000` stored spans.

### Dynamic Sampling Strategy ($\sigma$)
To prevent unbounded Mnesia memory allocation under extreme workloads, `sofia_tracer` applies dynamic head-based sampling:

$$\sigma(t) = \min\left(1.0, \frac{R_{\text{target}}}{\max(1.0, R_{\text{current}})}\right) \times \max\left(0.0, 1.0 - \frac{M_{\text{mnesia}}}{M_{\text{max}}}\right)$$

When throughput $R_{\text{current}}$ exceeds target $R_{\text{target}}$ or Mnesia memory $M_{\text{mnesia}}$ approaches limit $M_{\text{max}}$, non-sampled spans are dropped at edge entry points.

### Measuring Span Record Memory Live (`escript`)

You can measure a sample span record's serialized size and flat heap allocation dynamically on your BEAM runtime using `escript` and `erts_debug:flat_size/1`:

```erlang
#!/usr/bin/env escript
main(_) ->
    Span = {span, <<"1234567890abcdef">>, <<"1234567890abcdef">>, <<"1234567890abcdef">>,
            test_service, 'sofia@127.0.0.1', 1717366400000000, 1717366400000100, 100},
    Bin = term_to_binary(Span),
    ByteSize = byte_size(Bin),
    WordSize = erlang:system_info(wordsize),
    Words = erts_debug:flat_size(Span),
    HeapBytes = Words * WordSize,
    io:format("Word Size:                 ~p bytes (~p-bit BEAM VM)~n", [WordSize, WordSize * 8]),
    io:format("Serialized Span Footprint: ~p bytes~n", [ByteSize]),
    io:format("Heap Memory Allocation:    ~p bytes (~p words)~n", [HeapBytes, Words]).
```

---

## 6. Telemetry-Driven Routing Feedback Loop

A key architectural benefit of SOFIA's built-in tracing store (`sofia_tracer`) is establishing an automated **$O(1)$ feedback loop between observability and routing**.

When each span completes in `sofia_tracer`, it updates a lock-free public ETS table (`sofia_qos_ewma`) keyed by `{ServiceType, Node}` with an Exponentially Weighted Moving Average (EWMA) duration estimate:

```text
EWMA_t(S, n) = alpha * d_t + (1 - alpha) * EWMA_{t-1}(S, n)   (default alpha = 0.2)
```

Because this ETS update runs from in-memory span metadata even when adaptive sampling sets $\sigma(t) = 0$ and suppresses Mnesia persistence, QoS routing stays decoupled from span-table growth.

### How Telemetry Influences Routing Decisions:
1. Every completed service span updates the `{ServiceType, Node}` entry in `sofia_qos_ewma`.
2. When `sofia_router` selects a healthy endpoint, it performs an `O(1)` `ets:lookup/2` into `sofia_qos_ewma` (avoiding full Mnesia table scans).
3. Candidate endpoints are ranked lexicographically by `{BreakerState, MailboxLen, EWMA}`, directing traffic away from slow or degraded nodes with zero sidecar proxy overhead.

