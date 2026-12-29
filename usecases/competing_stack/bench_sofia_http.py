#!/usr/bin/env python3
"""Apples-to-apples HTTP-ingress benchmark for SOFIA Cowboy gateway.

Uses the exact same Python 8-worker client, TCP_NODELAY connections,
threading.Barrier synchronization, K=10 runs x 1,000 requests, and
exact 2,048-byte JSON payload as bench_competing_stack.py.
"""

import argparse
import concurrent.futures
import hashlib
import hmac
import http.client
import json
import math
import os
import socket
import subprocess
import threading
import time
from typing import Dict, List


class NoDelayHTTPConnection(http.client.HTTPConnection):
    def connect(self):
        super().connect()
        if self.sock is not None:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


def percentile(sorted_vals: List[float], p: float) -> float:
    idx = min(len(sorted_vals) - 1, max(0, int(round(p * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


def mean(vals: List[float]) -> float:
    return sum(vals) / float(len(vals)) if vals else 0.0


def std_sample(vals: List[float]) -> float:
    if len(vals) <= 1:
        return 0.0
    m = mean(vals)
    return math.sqrt(sum((x - m) ** 2 for x in vals) / float(len(vals) - 1))


def stats_summary(runs: List[List[float]]) -> Dict[str, float]:
    run_means = [mean(r) for r in runs]
    pooled = sorted(v for r in runs for v in r)
    gmean = mean(pooled)
    rstd = std_sample(run_means)
    margin = 1.96 * rstd / math.sqrt(float(len(runs)))
    return {
        "total_samples": len(pooled),
        "k_runs": len(runs),
        "mean_us": round(gmean, 4),
        "run_std_us": round(rstd, 4),
        "ci95_low_us": round(gmean - margin, 4),
        "ci95_high_us": round(gmean + margin, 4),
        "min_us": round(pooled[0], 4),
        "p50_us": round(percentile(pooled, 0.50), 4),
        "p95_us": round(percentile(pooled, 0.95), 4),
        "p99_us": round(percentile(pooled, 0.99), 4),
        "p99_9_us": round(percentile(pooled, 0.999), 4),
        "max_us": round(pooled[-1], 4),
    }


def collect_docker_stats(container_name: str) -> Dict[str, dict]:
    out: Dict[str, dict] = {}
    try:
        raw = subprocess.check_output(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}", container_name],
            text=True,
            stderr=subprocess.DEVNULL,
        )
        for line in raw.strip().splitlines():
            if not line.strip():
                continue
            item = json.loads(line)
            out[item["Name"]] = {
                "cpu_perc": item.get("CPUPerc", "N/A"),
                "mem_usage": item.get("MemUsage", "N/A"),
                "mem_perc": item.get("MemPerc", "N/A"),
            }
    except Exception:
        pass
    return out


def build_payload_2048() -> bytes:
    base = {
        "method": "payment_gateway_charge",
        "payload": {
            "patient_id": "pat_9901",
            "billing_cents": 12500,
            "method": "stripe",
            "clinical_context": "",
        },
    }
    pad_len = 2048 - len(json.dumps(base).encode("utf-8"))
    assert pad_len >= 0
    base["payload"]["clinical_context"] = "p" * pad_len
    body_bytes = json.dumps(base).encode("utf-8")
    assert len(body_bytes) == 2048, f"Expected 2048 bytes, got {len(body_bytes)}"
    return body_bytes


def run_benchmark(host: str, port: int, per_run: int, k_runs: int, workers: int,
                  output_path: str, container_name: str):
    body_bytes = build_payload_2048()
    conns = [NoDelayHTTPConnection(host, port, timeout=10.0) for _ in range(workers)]
    all_runs: List[List[float]] = []
    throughputs: List[float] = []

    def make_headers() -> Dict[str, str]:
        ts_str = str(int(time.time()))
        sign_msg = b"comp_client." + ts_str.encode("ascii") + b"." + body_bytes
        sig_hex = hmac.new(b"comp_shared_secret", sign_msg, hashlib.sha256).hexdigest()
        return {
            "Content-Type": "application/json",
            "x-sofia-client-id": "comp_client",
            "x-sofia-timestamp": ts_str,
            "x-sofia-signature": sig_hex,
        }

    def worker_batch(wid: int, count: int, headers: Dict[str, str], barrier: threading.Barrier):
        conn = conns[wid]
        local_lats: List[float] = []
        barrier.wait()
        for _ in range(count):
            t0 = time.perf_counter_ns()
            conn.request("POST", "/api/v1/service/payment_processor", body=body_bytes, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            t1 = time.perf_counter_ns()
            if resp.status != 200 or b'"success"' not in raw:
                raise RuntimeError(f"Unexpected SOFIA HTTP response {resp.status}: {raw!r}")
            local_lats.append((t1 - t0) / 1000.0)
        return local_lats

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            warm_headers = make_headers()
            warm_per_worker = max(5, 50 // workers)
            warm_barrier = threading.Barrier(workers + 1)
            warm_futs = [
                pool.submit(worker_batch, wid, warm_per_worker, warm_headers, warm_barrier)
                for wid in range(workers)
            ]
            warm_barrier.wait()
            for fut in warm_futs:
                fut.result()

            base_count = per_run // workers
            rem = per_run % workers
            counts = [base_count + (1 if wid < rem else 0) for wid in range(workers)]

            for run_idx in range(k_runs):
                headers = make_headers()
                barrier = threading.Barrier(workers + 1)
                futs = [
                    pool.submit(worker_batch, wid, counts[wid], headers, barrier)
                    for wid in range(workers)
                ]
                barrier.wait()
                wall_start = time.perf_counter_ns()
                results = [fut.result() for fut in futs]
                wall_end = time.perf_counter_ns()

                elapsed_s = max(1e-6, (wall_end - wall_start) / 1e9)
                thr = per_run / elapsed_s
                throughputs.append(thr)

                lats = [v for sub in results for v in sub]
                all_runs.append(lats)
                print(
                    f"  SOFIA HTTP Run {run_idx + 1}/{k_runs} (workers={workers}): "
                    f"mean={mean(lats):.2f} us | thr={thr:.1f} req/s",
                    flush=True,
                )

        container_stats = collect_docker_stats(container_name)
    finally:
        for c in conns:
            try:
                c.close()
            except Exception:
                pass

    summary = stats_summary(all_runs)
    summary["mean_throughput_rps"] = round(mean(throughputs), 2)

    output = {
        "meta": {
            "stack": "SOFIA Cowboy HTTP-Ingress Gateway (Erlang/OTP 27, 8 stages)",
            "per_run_iterations": per_run,
            "concurrency": workers,
            "payload_bytes": len(body_bytes),
            "cpu_limits": "uncapped",
            "k_runs": k_runs,
            "timestamp_utc": int(time.time()),
        },
        "total_composite": summary,
        "container_stats": container_stats,
    }
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2)

    print(
        f"SOFIA HTTP-Ingress (N={summary['total_samples']}, K={k_runs}, concurrency={workers}, "
        f"payload={len(body_bytes)}B): Mean={summary['mean_us']:.2f} us "
        f"(95% CI [{summary['ci95_low_us']:.2f}, {summary['ci95_high_us']:.2f}]) | "
        f"P50={summary['p50_us']:.2f} | P99={summary['p99_us']:.2f} | "
        f"P99.9={summary['p99_9_us']:.2f} | Max={summary['max_us']:.2f} us | "
        f"Thr={summary['mean_throughput_rps']:.1f} req/s"
    )
    print(f"Wrote SOFIA HTTP-ingress JSON to {output_path}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", type=str, default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument("--per-run", type=int, default=1000)
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--container", type=str, default="sofia-http-bench")
    parser.add_argument(
        "--output",
        type=str,
        default=os.path.join("benchmarks", "results", "sofia_http_results.json"),
    )
    args = parser.parse_args()
    run_benchmark(args.host, args.port, args.per_run, args.runs, args.workers,
                  args.output, args.container)


if __name__ == "__main__":
    main()
