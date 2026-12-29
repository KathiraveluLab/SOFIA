-module(cloudi_bench_service).
-behaviour(cloudi_service).

%% CloudI internal Erlang service for same-BEAM head-to-head comparison with SOFIA.
%% Exports standard CloudI callbacks and a driver function `run_bench/0,2`.

-export([cloudi_service_init/4,
         cloudi_service_handle_request/11,
         cloudi_service_handle_info/3,
         cloudi_service_terminate/3,
         run_bench/0,
         run_bench/2]).

-record(state, {}).

cloudi_service_init(_Args, _Prefix, _Timeout, Dispatcher) ->
    cloudi_service:subscribe(Dispatcher, "echo"),
    {ok, #state{}}.

cloudi_service_handle_request(_RequestType, _Name, _Pattern,
                              _RequestInfo, Request,
                              _Timeout, _Priority, _TransId, _Source,
                              State, _Dispatcher) ->
    {reply, Request, State}.

cloudi_service_handle_info(_Request, State, _Dispatcher) ->
    {noreply, State}.

cloudi_service_terminate(_Reason, _Timeout, _State) ->
    ok.

run_bench() ->
    run_bench(5000, 10).

run_bench(PerRun, KRuns) ->
    %% Create minimal empty CloudI config so boot measures pure CloudI core + 1 echo service
    ConfPath = "/tmp/bench_cloudi.conf",
    ok = file:write_file(ConfPath, ""),
    application:set_env(cloudi_x_cpg, node_type, all),
    application:set_env(cloudi_x_cpg, group_storage, cloudi_x_trie),
    application:set_env(cloudi_x_cpg, scope, [cpg_default_scope]),
    application:set_env(cloudi_core, uuid_v1_variant, rfc4122),
    application:set_env(cloudi_core, monkey_latency, false),
    application:set_env(cloudi_core, monkey_chaos, false),
    application:set_env(cloudi_core, configuration, ConfPath),

    %% Measure cold-boot startup of CloudI internal service API
    BootStart = erlang:monotonic_time(nanosecond),
    {ok, _} = application:ensure_all_started(cloudi_core),
    {ok, [_ServiceId]} = cloudi_service_api:services_add(
        [[{prefix, "/bench/"},
          {module, ?MODULE},
          {count_process, 1}]],
        infinity
    ),
    BootEnd = erlang:monotonic_time(nanosecond),
    BootMs = (BootEnd - BootStart) / 1.0e6,

    timer:sleep(200),
    Context = cloudi:new(),
    Payload = <<"ping">>,

    %% Warmup
    lists:foreach(fun(_) ->
        {{ok, _}, _} = cloudi:send_sync(Context, "/bench/echo", Payload)
    end, lists:seq(1, 100)),

    %% K independent runs of service discovery + internal request-reply
    Runs = [
        [begin
            T1 = erlang:monotonic_time(nanosecond),
            {{ok, _}, _} = cloudi:send_sync(Context, "/bench/echo", Payload),
            T2 = erlang:monotonic_time(nanosecond),
            (T2 - T1) / 1000.0
        end || _ <- lists:seq(1, PerRun)]
     || _ <- lists:seq(1, KRuns)],

    RunMeans = [mean(R) || R <- Runs],
    Pooled = lists:sort(lists:append(Runs)),
    NTotal = length(Pooled),
    GMean = mean(Pooled),
    RStd = std_sample(RunMeans),
    CiMargin = 1.96 * RStd / math:sqrt(float(KRuns)),
    MemMb = erlang:memory(total) / 1048576.0,

    %% Concurrent client throughput scaling (initialize CloudI contexts before timing window)
    ClientLevels = [1, 4, 16, 64, 256],
    ThrEntries = lists:map(fun(NumClients) ->
        OpsPerClient = 100,
        Parent = self(),
        Workers = [spawn_link(fun() ->
            C = cloudi:new(),
            Parent ! {ready, self()},
            receive go -> ok end,
            lists:foreach(fun(_) ->
                {{ok, _}, _} = cloudi:send_sync(C, "/bench/echo", Payload)
            end, lists:seq(1, OpsPerClient)),
            Parent ! {done, self()}
        end) || _ <- lists:seq(1, NumClients)],
        [receive {ready, W} -> ok end || W <- Workers],
        Wall0 = erlang:monotonic_time(nanosecond),
        [W ! go || W <- Workers],
        [receive {done, W} -> ok end || W <- Workers],
        Wall1 = erlang:monotonic_time(nanosecond),
        ElapsedSec = erlang:max(1.0e-6, (Wall1 - Wall0) / 1.0e9),
        Thr = (NumClients * OpsPerClient) / ElapsedSec,
        lists:flatten(io_lib:format("{\"clients\": ~b, \"throughput_rps\": ~.2f}", [NumClients, Thr]))
    end, ClientLevels),

    Json = io_lib:format(
        "{\n"
        "  \"meta\": {\n"
        "    \"runtime\": \"CloudI internal Erlang service\",\n"
        "    \"otp_release\": \"~s\",\n"
        "    \"per_run\": ~b,\n"
        "    \"k_runs\": ~b,\n"
        "    \"timestamp_utc\": ~b\n"
        "  },\n"
        "  \"cloudi\": {\n"
        "    \"boot_ms\": ~.2f,\n"
        "    \"beam_memory_mb\": ~.4f,\n"
        "    \"total_samples\": ~b,\n"
        "    \"mean_us\": ~.4f,\n"
        "    \"run_std_us\": ~.4f,\n"
        "    \"ci95_low_us\": ~.4f,\n"
        "    \"ci95_high_us\": ~.4f,\n"
        "    \"p50_us\": ~.4f,\n"
        "    \"p99_us\": ~.4f,\n"
        "    \"p99_9_us\": ~.4f,\n"
        "    \"max_us\": ~.4f,\n"
        "    \"client_throughput\": [~s]\n"
        "  }\n"
        "}\n",
        [erlang:system_info(otp_release), PerRun, KRuns, erlang:system_time(second),
         BootMs, MemMb, NTotal, GMean, RStd,
         GMean - CiMargin, GMean + CiMargin,
         percentile(Pooled, 0.50), percentile(Pooled, 0.99),
         percentile(Pooled, 0.999), lists:last(Pooled),
         string:join(ThrEntries, ", ")]
    ),
    OutPath = "benchmarks/results/cloudi_raw.json",
    ok = filelib:ensure_dir(OutPath),
    ok = file:write_file(OutPath, Json),
    io:format("CloudI Mean=~.2f us (95% CI [~.2f, ~.2f]) | P50=~.2f | P99=~.2f | Boot=~.2f ms | Mem=~.2f MB~n",
              [GMean, GMean - CiMargin, GMean + CiMargin,
               percentile(Pooled, 0.50), percentile(Pooled, 0.99), BootMs, MemMb]),
    ok.

mean([]) -> 0.0;
mean(L) -> lists:sum(L) / float(length(L)).

std_sample(L) when length(L) =< 1 -> 0.0;
std_sample(L) ->
    M = mean(L),
    math:sqrt(lists:sum([(X - M) * (X - M) || X <- L]) / float(length(L) - 1)).

percentile(Sorted, P) ->
    Len = length(Sorted),
    Idx = erlang:min(Len, erlang:max(1, round(Len * P))),
    lists:nth(Idx, Sorted).
