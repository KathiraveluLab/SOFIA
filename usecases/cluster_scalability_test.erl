-module(cluster_scalability_test).
-export([run/0, run/1,
         bench_discover_local/2,
         bench_qos_route_local/2,
         bench_config_sync_local/1,
         bench_node_throughput/4]).

%% Multi-node distributed BEAM cluster scalability benchmark.
%% Measures node-local registry discovery, remote-safe QoS routing,
%% synchronous LWW config broadcast (rpc:multicall), aggregate throughput,
%% and per-node BEAM memory across cluster sizes M = 1..5.
%% All timing executes inside the cluster nodes themselves (no test-driver
%% rpc:call overhead in measured latencies).

run() ->
    run(2).

run(NodeCount) when is_integer(NodeCount), NodeCount >= 1 ->
    {ok, Host} = inet:gethostname(),
    Nodes = [list_to_atom("sofia_node" ++ integer_to_list(I) ++ "@" ++ Host)
             || I <- lists:seq(1, NodeCount)],
    io:format("=== Cluster Scalability Benchmark (M=~b nodes) ===~n", [NodeCount]),

    lists:foreach(fun(N) -> ok = wait_for_node(N, 20) end, Nodes),
    %% Form full mesh across all nodes
    lists:foreach(fun(N1) ->
        lists:foreach(fun(N2) ->
            case N1 =:= N2 of
                true -> ok;
                false -> pong = rpc:call(N1, net_adm, ping, [N2])
            end
        end, Nodes)
    end, Nodes),
    timer:sleep(300),

    Origin = hd(Nodes),
    Target = lists:last(Nodes),

    %% Spawn and register a remote service worker on Target
    RemotePid = rpc:call(Target, erlang, spawn, [fun() ->
        Loop = fun L() ->
            receive
                {'$gen_call', From, ping} ->
                    gen_server:reply(From, pong),
                    L();
                stop -> ok;
                _ -> L()
            end
        end,
        Loop()
    end]),
    ok = rpc:call(Target, sofia_registry, register_service, [cluster_svc, RemotePid]),
    timer:sleep(300),

    Iterations = 1000,
    ConfigIters = 300,

    %% 1. On-node service discovery (times local pg lookup inside Origin)
    DiscLats = rpc:call(Origin, ?MODULE, bench_discover_local, [cluster_svc, Iterations]),
    true = is_list(DiscLats),

    %% 2. On-node QoS routing (local at M=1; cross-node mailbox+breaker RPC at M>=2)
    RouteLats = rpc:call(Origin, ?MODULE, bench_qos_route_local, [cluster_svc, Iterations]),
    true = is_list(RouteLats),

    %% 3. On-node synchronous LWW config broadcast (rpc:multicall to peers with 5s timeout)
    CfgLats = rpc:call(Origin, ?MODULE, bench_config_sync_local, [ConfigIters]),
    true = is_list(CfgLats),

    %% 4. Cross-node invocation throughput (concurrent node-local workers behind a barrier)
    OpsPerNode = 500,
    Parent = self(),
    Workers = [spawn_link(N, ?MODULE, bench_node_throughput, [cluster_svc, OpsPerNode, Parent, self()])
               || N <- Nodes],
    [receive {ready, W} -> ok end || W <- Workers],
    WallStart = erlang:monotonic_time(nanosecond),
    [W ! go || W <- Workers],
    [receive {node_done, W} -> ok end || W <- Workers],
    WallEnd = erlang:monotonic_time(nanosecond),
    ElapsedSec = erlang:max(1.0e-6, (WallEnd - WallStart) / 1.0e9),
    Throughput = (NodeCount * OpsPerNode) / ElapsedSec,

    %% 5. Memory per node
    NodeMemsMb = [rpc:call(N, erlang, memory, [total]) / 1048576.0 || N <- Nodes],
    AvgMemMb = mean(NodeMemsMb),

    %% Clean up service
    ok = rpc:call(Target, sofia_registry, deregister_service, [cluster_svc, RemotePid]),
    RemotePid ! stop,

    DiscSorted = lists:sort(DiscLats),
    RouteSorted = lists:sort(RouteLats),
    CfgSorted = lists:sort(CfgLats),

    Entry = io_lib:format(
        "{\"nodes\": ~b, \"discovery_mean_us\": ~.4f, \"discovery_p99_us\": ~.4f, "
        "\"qos_route_mean_us\": ~.4f, \"qos_route_p99_us\": ~.4f, "
        "\"config_sync_mean_us\": ~.4f, \"config_sync_p99_us\": ~.4f, "
        "\"throughput_rps\": ~.2f, \"avg_node_memory_mb\": ~.4f}",
        [NodeCount,
         mean(DiscLats), percentile(DiscSorted, 0.99),
         mean(RouteLats), percentile(RouteSorted, 0.99),
         mean(CfgLats), percentile(CfgSorted, 0.99),
         Throughput, AvgMemMb]
    ),
    Path = "benchmarks/results/cluster_node_" ++ integer_to_list(NodeCount) ++ ".json",
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Path, Entry ++ "\n"),
    io:format("M=~b | Disc=~.2f us | QoSRoute=~.2f us | ConfigSync=~.2f us | Thr=~b req/s | AvgMem=~.2f MB~n",
              [NodeCount, mean(DiscLats), mean(RouteLats), mean(CfgLats), round(Throughput), AvgMemMb]),
    ok.

bench_discover_local(Svc, Iterations) ->
    _ = [sofia_registry:discover(Svc) || _ <- lists:seq(1, 50)],
    [begin
        T1 = erlang:monotonic_time(nanosecond),
        {ok, _} = sofia_registry:discover(Svc),
        T2 = erlang:monotonic_time(nanosecond),
        (T2 - T1) / 1000.0
    end || _ <- lists:seq(1, Iterations)].

bench_qos_route_local(Svc, Iterations) ->
    RouteFun = fun(_, Pids) -> {ok, hd(Pids)} end,
    _ = [sofia_router:route(Svc, #{}, RouteFun) || _ <- lists:seq(1, 20)],
    [begin
        T1 = erlang:monotonic_time(nanosecond),
        {ok, _} = sofia_router:route(Svc, #{}, RouteFun),
        T2 = erlang:monotonic_time(nanosecond),
        (T2 - T1) / 1000.0
    end || _ <- lists:seq(1, Iterations)].

bench_config_sync_local(Iterations) ->
    _ = [sofia_config:set(cluster_cfg_warmup, I, 5000) || I <- lists:seq(1, 10)],
    [begin
        T1 = erlang:monotonic_time(nanosecond),
        ok = sofia_config:set(cluster_cfg_key, I, 5000),
        T2 = erlang:monotonic_time(nanosecond),
        (T2 - T1) / 1000.0
    end || I <- lists:seq(1, Iterations)].

bench_node_throughput(Svc, OpsPerNode, Parent, _Ref) ->
    _ = [begin
        {ok, P} = sofia_registry:discover(Svc),
        pong = gen_server:call(P, ping)
    end || _ <- lists:seq(1, 20)],
    Parent ! {ready, self()},
    receive go -> ok end,
    lists:foreach(fun(_) ->
        {ok, P} = sofia_registry:discover(Svc),
        pong = gen_server:call(P, ping)
    end, lists:seq(1, OpsPerNode)),
    Parent ! {node_done, self()}.

wait_for_node(_Node, 0) -> {error, timeout};
wait_for_node(Node, Retries) ->
    case net_adm:ping(Node) of
        pong -> ok;
        pang -> timer:sleep(500), wait_for_node(Node, Retries - 1)
    end.

mean([]) -> 0.0;
mean(L) -> lists:sum(L) / float(length(L)).

percentile(Sorted, P) ->
    Len = length(Sorted),
    Idx = erlang:min(Len, erlang:max(1, round(Len * P))),
    lists:nth(Idx, Sorted).
