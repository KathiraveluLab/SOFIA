-module(cluster_scalability_test).
-export([run/0, run/1]).

%% Multi-node distributed BEAM cluster scalability benchmark.
%% Measures cross-node registry discovery, remote-safe QoS routing,
%% LWW config broadcast, aggregate throughput, and per-node BEAM memory
%% across cluster sizes M = 1..5 (passed by run_cluster_scalability.sh).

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

    %% 1. Cross-node service discovery
    DiscLats = [begin
        T1 = erlang:monotonic_time(nanosecond),
        {ok, _} = rpc:call(Origin, sofia_registry, discover, [cluster_svc]),
        T2 = erlang:monotonic_time(nanosecond),
        (T2 - T1) / 1000.0
    end || _ <- lists:seq(1, Iterations)],

    %% 2. Cross-node QoS routing (exercises remote-safe get_mailbox_len/1 and EWMA)
    RouteFun = fun(_, Pids) -> {ok, hd(Pids)} end,
    RouteLats = [begin
        T1 = erlang:monotonic_time(nanosecond),
        {ok, _} = rpc:call(Origin, sofia_router, route, [cluster_svc, #{}, RouteFun]),
        T2 = erlang:monotonic_time(nanosecond),
        (T2 - T1) / 1000.0
    end || _ <- lists:seq(1, Iterations)],

    %% 3. Cross-node LWW config broadcast
    CfgLats = [begin
        T1 = erlang:monotonic_time(nanosecond),
        ok = rpc:call(Origin, sofia_config, set, [cluster_cfg_key, I]),
        T2 = erlang:monotonic_time(nanosecond),
        (T2 - T1) / 1000.0
    end || I <- lists:seq(1, ConfigIters)],

    %% 4. Cross-node invocation throughput (concurrent callers across all nodes)
    OpsPerNode = 200,
    Parent = self(),
    WallStart = erlang:monotonic_time(nanosecond),
    Workers = [spawn_link(fun() ->
        lists:foreach(fun(_) ->
            {ok, P} = rpc:call(N, sofia_registry, discover, [cluster_svc]),
            pong = rpc:call(N, gen_server, call, [P, ping])
        end, lists:seq(1, OpsPerNode)),
        Parent ! {node_done, self()}
    end) || N <- Nodes],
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
