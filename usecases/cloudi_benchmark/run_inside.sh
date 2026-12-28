#!/usr/bin/env bash
set -euo pipefail

PER_RUN="${1:-5000}"
K_RUNS="${2:-10}"

echo "=== Staging SOFIA & CloudI inside container ==="
rm -rf /tmp/sofia_cloudi_run
mkdir -p /tmp/sofia_cloudi_run/benchmarks/results
cp -a /workspace/src /workspace/usecases /workspace/rebar.config /workspace/rebar.lock /tmp/sofia_cloudi_run/
cd /tmp/sofia_cloudi_run

CLOUDI_PA="$(ls -d /opt/cloudi/lib/cloudi-*/lib/cloudi*/ebin | tr '\n' ' ')"
ERLC_PA=""
for d in $CLOUDI_PA; do
    ERLC_PA="$ERLC_PA -pa $d"
done
echo "Found $(echo "$CLOUDI_PA" | wc -w) CloudI ebin directories."

echo "=== Running CloudI internal Erlang service benchmark ==="
erl -noshell -eval "io:format(\"Same-BEAM OTP ~s (ERTS ~s) Schedulers=~b~n\", [erlang:system_info(otp_release), erlang:system_info(version), erlang:system_info(schedulers_online)]), halt()."
# shellcheck disable=SC2086
erlc $ERLC_PA -o /tmp usecases/cloudi_benchmark/cloudi_bench_service.erl
# shellcheck disable=SC2086
erl -noshell -pa /tmp $CLOUDI_PA -eval "cloudi_bench_service:run_bench(${PER_RUN}, ${K_RUNS}), init:stop()."

echo "=== Running SOFIA in-process OTP benchmark on exact same BEAM ==="
# Exclude cloudi_bench_service.erl from rebar3 copy to keep compile quiet
rm -rf usecases/cloudi_benchmark
rebar3 compile
erl -noshell -pa _build/default/lib/*/ebin -eval "sofia_bench:run_same_beam_echo(${PER_RUN}, ${K_RUNS}), init:stop()."

echo "=== Merging CloudI + SOFIA comparison JSON ==="
python3 - <<'EOF'
import json, os, time
with open("benchmarks/results/cloudi_raw.json", "r", encoding="utf-8") as f:
    cloudi_doc = json.load(f)
with open("benchmarks/results/sofia_same_beam_raw.json", "r", encoding="utf-8") as f:
    sofia_doc = json.load(f)
merged = {
    "meta": {
        "cloudi_version": "2.0.7",
        "otp_release": cloudi_doc["meta"].get("otp_release"),
        "per_run": cloudi_doc["meta"].get("per_run"),
        "k_runs": cloudi_doc["meta"].get("k_runs"),
        "timestamp_utc": int(time.time()),
        "environment": "Same Ubuntu 24.04 / Erlang OTP container"
    },
    "cloudi": cloudi_doc["cloudi"],
    "sofia": sofia_doc["sofia"]
}
out_path = "/workspace/benchmarks/results/cloudi_comparison.json"
os.makedirs(os.path.dirname(out_path), exist_ok=True)
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(merged, f, indent=2)
print(f"Wrote merged same-BEAM comparison to {out_path}")
EOF
