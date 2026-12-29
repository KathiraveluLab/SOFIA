#!/usr/bin/env python3
"""End-to-end composite benchmark for Envoy + Consul + Redis + HTTP backend.

Mirrors SOFIA's Healthcare & Finance Interconnection pipeline stage-by-stage:
  1. Redis atomic token-bucket rate-limit check (Lua EVAL)
  2. Redis auth secret fetch + HMAC-SHA256 verification
  3. Consul KV contract schema fetch + validation
  4. Consul health/service discovery lookup
  5. HTTP invocation through Envoy sidecar proxy (with circuit breaker config)
  6. Redis 2-step Saga state persistence (SET + HSET + HSET + SET)

Uses only the Python standard library.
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
from typing import Dict, List, Tuple


TOKEN_BUCKET_LUA = (
    "local key = KEYS[1] "
    "local cap = tonumber(ARGV[1]) "
    "local rate = tonumber(ARGV[2]) "
    "local now = tonumber(ARGV[3]) "
    "local vals = redis.call('HMGET', key, 'tokens', 'ts') "
    "local tokens = tonumber(vals[1]) or cap "
    "local ts = tonumber(vals[2]) or now "
    "tokens = math.min(cap, tokens + (now - ts) * rate) "
    "if tokens >= 1 then "
    "  redis.call('HMSET', key, 'tokens', tokens - 1, 'ts', now) "
    "  return 1 "
    "end "
    "return 0"
)


class RedisRespClient:
    def __init__(self, host: str = "127.0.0.1", port: int = 6379):
        self.sock = socket.create_connection((host, port), timeout=5.0)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""

    def close(self):
        self.sock.close()

    def _encode_cmd(self, *args) -> bytes:
        parts = [f"*{len(args)}\r\n".encode("ascii")]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode("utf-8")
            parts.append(f"${len(b)}\r\n".encode("ascii"))
            parts.append(b + b"\r\n")
        return b"".join(parts)

    def _read_line(self) -> bytes:
        while b"\r\n" not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("Redis connection closed")
            self.buf += chunk
        idx = self.buf.index(b"\r\n")
        line = self.buf[:idx]
        self.buf = self.buf[idx + 2 :]
        return line

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("Redis connection closed")
            self.buf += chunk
        data = self.buf[:n]
        self.buf = self.buf[n:]
        return data

    def _read_resp(self):
        line = self._read_line()
        prefix = line[:1]
        rest = line[1:]
        if prefix == b"+":
            return rest.decode("utf-8")
        if prefix == b":":
            return int(rest)
        if prefix == b"$":
            length = int(rest)
            if length == -1:
                return None
            data = self._read_exact(length)
            self._read_exact(2)
            return data
        if prefix == b"-":
            raise RuntimeError(f"Redis error: {rest.decode('utf-8', errors='replace')}")
        if prefix == b"*":
            count = int(rest)
            return [self._read_resp() for _ in range(count)]
        return line

    def cmd(self, *args):
        self.sock.sendall(self._encode_cmd(*args))
        return self._read_resp()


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


def setup_dependencies(redis_cli: RedisRespClient, consul_conn: http.client.HTTPConnection, envoy_port: int = 10000):
    redis_cli.cmd("SET", "auth:comp_client", "comp_shared_secret")
    sha = redis_cli.cmd("SCRIPT", "LOAD", TOKEN_BUCKET_LUA)
    if isinstance(sha, bytes):
        sha = sha.decode("ascii")

    contract = {
        "methods": {
            "payment_gateway_charge": {
                "input_schema": {
                    "patient_id": "str",
                    "billing_cents": "int",
                    "method": "str",
                }
            }
        }
    }
    consul_conn.request("PUT", "/v1/kv/contracts/payment_processor", json.dumps(contract))
    consul_conn.getresponse().read()

    svc_reg = {
        "ID": "payment_processor_1",
        "Name": "payment_processor",
        "Address": "127.0.0.1",
        "Port": envoy_port,
    }
    consul_conn.request("PUT", "/v1/agent/service/register", json.dumps(svc_reg))
    consul_conn.getresponse().read()
    return sha


def validate_contract(contract: dict, method: str, payload: dict) -> bool:
    schema = contract["methods"][method]["input_schema"]
    for key, expected in schema.items():
        if key not in payload:
            return False
        if expected == "str" and not isinstance(payload[key], str):
            return False
        if expected == "int" and not isinstance(payload[key], int):
            return False
    return True


def collect_docker_stats() -> Dict[str, dict]:
    names = ["sofia-comp-redis", "sofia-comp-consul", "sofia-comp-envoy", "sofia-comp-backend"]
    out: Dict[str, dict] = {}
    try:
        raw = subprocess.check_output(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"] + names,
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


class NoDelayHTTPConnection(http.client.HTTPConnection):
    def connect(self):
        super().connect()
        if self.sock is not None:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


def run_benchmark(per_run: int, k_runs: int, output_path: str,
                  redis_port: int = 6379, consul_port: int = 8500, envoy_port: int = 10000,
                  workers: int = 8):
    setup_redis = RedisRespClient("127.0.0.1", redis_port)
    setup_consul = NoDelayHTTPConnection("127.0.0.1", consul_port, timeout=10.0)
    lua_sha = setup_dependencies(setup_redis, setup_consul, envoy_port)
    setup_redis.close()
    setup_consul.close()

    base_payload = {"patient_id": "pat_9901", "billing_cents": 12500, "method": "stripe", "clinical_context": ""}
    pad_len = 2048 - len(json.dumps(base_payload).encode("utf-8"))
    assert pad_len >= 0
    payload = dict(base_payload, clinical_context="p" * pad_len)
    body_bytes = json.dumps(payload).encode("utf-8")
    assert len(body_bytes) == 2048
    ts_str = str(int(time.time()))
    sign_msg = b"comp_client." + ts_str.encode("ascii") + b"." + body_bytes
    expected_sig = hmac.new(b"comp_shared_secret", sign_msg, hashlib.sha256).hexdigest()

    stage_keys = (
        "rate_limiter_redis",
        "hmac_auth_redis",
        "contract_consul_kv",
        "discovery_consul",
        "invoke_envoy_proxy",
        "saga_redis",
    )
    stage_runs: Dict[str, List[List[float]]] = {"total_composite": []}
    for sk in stage_keys:
        stage_runs[sk] = []
    throughputs: List[float] = []

    worker_conns = [
        (
            RedisRespClient("127.0.0.1", redis_port),
            NoDelayHTTPConnection("127.0.0.1", consul_port, timeout=10.0),
            NoDelayHTTPConnection("127.0.0.1", envoy_port, timeout=10.0),
        )
        for _ in range(workers)
    ]

    def one_iteration(wid: int, redis_cli: RedisRespClient,
                      consul_conn: NoDelayHTTPConnection,
                      envoy_conn: NoDelayHTTPConnection) -> Tuple[float, Dict[str, float]]:
        t0 = time.perf_counter_ns()

        # 1. Redis atomic token bucket
        t_rl0 = time.perf_counter_ns()
        res_rl = redis_cli.cmd("EVALSHA", lua_sha, "1", "rl:comp_client", "1000000000", "1000000000", str(time.time()))
        assert res_rl == 1
        t_rl1 = time.perf_counter_ns()

        # 2. Redis auth secret lookup + HMAC-SHA256 verification
        t_au0 = time.perf_counter_ns()
        secret = redis_cli.cmd("GET", "auth:comp_client")
        computed = hmac.new(secret, sign_msg, hashlib.sha256).hexdigest()
        assert hmac.compare_digest(computed, expected_sig)
        t_au1 = time.perf_counter_ns()

        # 3. Consul KV contract fetch + schema validation
        t_ct0 = time.perf_counter_ns()
        consul_conn.request("GET", "/v1/kv/contracts/payment_processor?raw")
        ct_body = consul_conn.getresponse().read()
        contract = json.loads(ct_body.decode("utf-8"))
        assert validate_contract(contract, "payment_gateway_charge", payload)
        transformed = {
            "customer_ref": payload["patient_id"],
            "amount": payload["billing_cents"],
            "clinical_context": payload["clinical_context"],
        }
        t_ct1 = time.perf_counter_ns()

        # 4. Consul health/service discovery
        t_ds0 = time.perf_counter_ns()
        consul_conn.request("GET", "/v1/health/service/payment_processor?passing")
        ds_body = consul_conn.getresponse().read()
        svcs = json.loads(ds_body.decode("utf-8"))
        assert len(svcs) >= 1
        t_ds1 = time.perf_counter_ns()

        # 5. HTTP invocation through Envoy sidecar proxy
        t_ev0 = time.perf_counter_ns()
        tx_bytes = json.dumps(transformed).encode("utf-8")
        envoy_conn.request(
            "POST",
            "/payment",
            body=tx_bytes,
            headers={"Content-Type": "application/json"},
        )
        ev_resp = envoy_conn.getresponse().read()
        assert b"success" in ev_resp
        t_ev1 = time.perf_counter_ns()

        # 6. Redis 2-step Saga state writes (per-worker saga keys mirror unique SOFIA saga IDs)
        saga_key = f"saga:comp_{wid}"
        saga_steps_key = f"saga:comp_{wid}:steps"
        t_sg0 = time.perf_counter_ns()
        redis_cli.cmd("SET", saga_key, "running")
        redis_cli.cmd("HSET", saga_steps_key, "step1", "ok")
        redis_cli.cmd("HSET", saga_steps_key, "step2", "ok")
        redis_cli.cmd("SET", saga_key, "completed")
        t_sg1 = time.perf_counter_ns()

        total_us = (t_sg1 - t0) / 1000.0
        return total_us, {
            "rate_limiter_redis": (t_rl1 - t_rl0) / 1000.0,
            "hmac_auth_redis": (t_au1 - t_au0) / 1000.0,
            "contract_consul_kv": (t_ct1 - t_ct0) / 1000.0,
            "discovery_consul": (t_ds1 - t_ds0) / 1000.0,
            "invoke_envoy_proxy": (t_ev1 - t_ev0) / 1000.0,
            "saga_redis": (t_sg1 - t_sg0) / 1000.0,
        }

    def worker_batch(wid: int, count: int, barrier: threading.Barrier):
        redis_cli, consul_conn, envoy_conn = worker_conns[wid]
        local_totals: List[float] = []
        local_stages: Dict[str, List[float]] = {k: [] for k in stage_keys}
        barrier.wait()
        for _ in range(count):
            tot, sd = one_iteration(wid, redis_cli, consul_conn, envoy_conn)
            local_totals.append(tot)
            for k in stage_keys:
                local_stages[k].append(sd[k])
        return local_totals, local_stages

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            # Concurrent warmup
            warmup_per_worker = max(5, 50 // workers)
            warm_barrier = threading.Barrier(workers + 1)
            warm_futs = [pool.submit(worker_batch, wid, warmup_per_worker, warm_barrier) for wid in range(workers)]
            warm_barrier.wait()
            for fut in warm_futs:
                fut.result()

            base_count = per_run // workers
            rem = per_run % workers
            counts = [base_count + (1 if wid < rem else 0) for wid in range(workers)]

            for _run_idx in range(k_runs):
                barrier = threading.Barrier(workers + 1)
                futs = [pool.submit(worker_batch, wid, counts[wid], barrier) for wid in range(workers)]
                barrier.wait()
                wall_start = time.perf_counter_ns()
                results = [fut.result() for fut in futs]
                wall_end = time.perf_counter_ns()

                elapsed_s = max(1e-6, (wall_end - wall_start) / 1e9)
                throughputs.append(per_run / elapsed_s)

                totals: List[float] = []
                per_stage: Dict[str, List[float]] = {k: [] for k in stage_keys}
                for w_totals, w_stages in results:
                    totals.extend(w_totals)
                    for k in stage_keys:
                        per_stage[k].extend(w_stages[k])

                stage_runs["total_composite"].append(totals)
                for k in stage_keys:
                    stage_runs[k].append(per_stage[k])
                print(
                    f"  Run {_run_idx + 1}/{k_runs} (workers={workers}): mean={mean(totals):.2f} us | thr={per_run / elapsed_s:.1f} req/s",
                    flush=True,
                )

        container_stats = collect_docker_stats()
    finally:
        for redis_cli, consul_conn, envoy_conn in worker_conns:
            for c in (redis_cli, consul_conn, envoy_conn):
                try:
                    c.close()
                except Exception:
                    pass

    summary = {k: stats_summary(v) for k, v in stage_runs.items()}
    summary["mean_throughput_rps"] = round(mean(throughputs), 2)

    output = {
        "meta": {
            "stack": "Envoy v1.29.1 + Consul v1.18.1 + Redis v7.2.4 + Python HTTP Backend",
            "per_run_iterations": per_run,
            "concurrency": workers,
            "payload_bytes": len(body_bytes),
            "cpu_limits": "uncapped",
            "k_runs": k_runs,
            "timestamp_utc": int(time.time()),
        },
        "stages": summary,
        "container_stats": container_stats,
    }
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2)

    tot = summary["total_composite"]
    print(
        f"Competing Stack Composite (N={tot['total_samples']}, K={k_runs}, concurrency={workers}): "
        f"Mean={tot['mean_us']:.2f} us (95% CI [{tot['ci95_low_us']:.2f}, {tot['ci95_high_us']:.2f}]) | "
        f"P50={tot['p50_us']:.2f} | P99={tot['p99_us']:.2f} | P99.9={tot['p99_9_us']:.2f} | "
        f"Max={tot['max_us']:.2f} us | Thr={summary['mean_throughput_rps']:.1f} req/s"
    )
    print(f"Wrote competing stack JSON to {output_path}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--per-run", type=int, default=1000)
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument(
        "--output",
        type=str,
        default=os.path.join("benchmarks", "results", "competing_stack_results.json"),
    )
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--consul-port", type=int, default=8500)
    parser.add_argument("--envoy-port", type=int, default=10000)
    args = parser.parse_args()
    run_benchmark(args.per_run, args.runs, args.output,
                  args.redis_port, args.consul_port, args.envoy_port,
                  args.workers)


if __name__ == "__main__":
    main()
