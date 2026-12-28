.PHONY: all test bench ablation scalability usecases sota-bench cluster cluster-scale competing-stack cloudi tables check clean

all: check

test:
	cd .. && rebar3 eunit

bench:
	cd .. && rebar3 shell --eval "sofia_bench:run(), init:stop()."

ablation:
	cd .. && rebar3 shell --eval "sofia_bench:run_ablation(), init:stop()."

scalability:
	cd .. && rebar3 shell --eval "sofia_bench:run_scalability_matrix(), init:stop()."

usecases:
	cd .. && rebar3 shell --eval "usecases_runner:run(), benchmark_usecases:run(full), init:stop()."

sota-bench:
	./run_sota_benchmarks.sh

cluster:
	./run_distributed_deployment.sh

cluster-scale:
	bash ./run_cluster_scalability.sh 5

competing-stack:
	bash ./competing_stack/run_competing_stack_bench.sh 1000 10

cloudi:
	bash ./cloudi_benchmark/run_cloudi_bench.sh 5000 10

tables:
	cd .. && python3 benchmarks/generate_paper_tables.py --strict

check: test bench usecases cluster
	@echo "All test suites, benchmarks, and clustered deployment verification passed cleanly!"

clean:
	cd .. && rebar3 clean
